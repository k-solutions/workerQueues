{-# LANGUAGE GHC2024            #-}
{-# LANGUAGE BangPatterns       #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings  #-}

-- | Sidekiq-compatible Redis/Valkey state store.
--
-- The store supports both an in-memory STM backend for tests/simulations and a
-- pooled networked Valkey backend. It also owns the capability-aware Lua
-- scripts and the asynchronous pipelined write-behind sync engine.
module WorkerQueue.JobStore
  ( -- * Lua Scripts for Redis/Valkey Capability-Aware Filtering
    claimExecutableBatchLua
  , promoteExecutableZSetLua

    -- * Valkey Client Configuration (re-exported for convenience)
  , ValkeyReadMode (..)
  , ValkeyConfig (..)
  , defaultValkeyConfig

    -- * Redis / Valkey Store & State Inspection
  , RedisStore (..)
  , ZSetEntry (..)
  , ClaimBatchParams (..)
  , newRedisStore
  , newValkeyStore
  , closeRedisStore
  , pushSidekiqQueueJob
  , pushSidekiqScheduledJob
  , claimExecutableBatch
  , promoteDueZSetJobs
  , acquireCronLock
  , getQueueItems
  , getWorkingLeases
  , getRetryZSet
  , getDeadZSet
  , setValkeyKeyEx
  , getValkeyKey
  , incrValkeyCounter

    -- * Asynchronous Pipelined Sync Engine
  , RedisOp (..)
  , RedisSyncHandle (..)
  , startRedisSyncEngine
  , stopRedisSyncEngine
  , flushRedisSyncNow
  , acknowledgeJobAsync
  , scheduleRetryAsync
  , sendToDlqAsync
  , recordWorkingLeaseAsync
  , incrementCounterAsync
  , setKeyExAsync
  ) where

import           Control.Concurrent        (ThreadId, forkIO,
                                            getNumCapabilities, killThread,
                                            threadDelay)
import           Control.Concurrent.STM    (STM, TBQueue, TVar, atomically,
                                            flushTBQueue, modifyTVar',
                                            newTBQueueIO, newTVarIO, readTVar,
                                            readTVarIO, writeTBQueue, writeTVar)
import           Control.Exception         (SomeAsyncException,
                                            displayException, fromException,
                                            throwIO, try)
import           Control.Monad             (unless, when)
import           Data.ByteString           (ByteString)
import qualified Data.ByteString           as BS
import qualified Data.ByteString.Char8     as B8
import           Data.Foldable             (for_)
import           Data.HashMap.Strict       (HashMap)
import qualified Data.HashMap.Strict       as HM
import           Data.HashSet              (HashSet)
import qualified Data.HashSet              as HS
import           Data.Int                  (Int64)
import           Data.IORef                (IORef, atomicModifyIORef', newIORef,
                                            writeIORef)
import           Data.List                 (partition)
import           Data.Pool                 (Pool, defaultPoolConfig,
                                            destroyAllResources, newPool,
                                            setNumStripes)
import           Data.Sequence             (Seq (..), (|>))
import qualified Data.Sequence             as Seq
import           System.IO                 (hPutStrLn, stderr)
import           Text.Read                 (readMaybe)
import           WorkerQueue.Json          (scanSidekiqJidFast)
import           WorkerQueue.Metrics       (Metrics, incRubySkipped)
import           WorkerQueue.JobStore.Transport
                                            (RespReply (..), ValkeyConfig (..),
                                            ValkeyConn, ValkeyReadMode (..),
                                            closeValkeyConn, defaultValkeyConfig,
                                            execValkeyCmd, execValkeyPipeline,
                                            openValkeyConn)
import           WorkerQueue.Sidekiq       (extractSidekiqClass)

--------------------------------------------------------------------------------
-- Lua Scripts for Capability-Aware Filtering
--------------------------------------------------------------------------------

-- | Exact Redis/Valkey Lua script for capability-aware batch claiming from `queue:<name>`.
-- Only claims jobs whose `wrapped` (ActiveJob) or `class` is in ARGV[2..N] (`registeredClasses`).
claimExecutableBatchLua :: ByteString
claimExecutableBatchLua =
  "local allowed = {}\n\
  \for i = 2, #ARGV do allowed[ARGV[i]] = true end\n\
  \local batch = {}\n\
  \local max_claim = tonumber(ARGV[1])\n\
  \local chunk = math.max(max_claim * 2, 256)\n\
  \local max_scan = math.max(max_claim * 64, 8192)\n\
  \local scanned, removed = 0, 0\n\
  \while #batch < max_claim and scanned < max_scan do\n\
  \  local kept = scanned - removed\n\
  \  local items = redis.call('LRANGE', KEYS[1], -(kept + chunk), -(kept + 1))\n\
  \  if #items == 0 then break end\n\
  \  for i = #items, 1, -1 do\n\
  \    if #batch >= max_claim then break end\n\
  \    local raw = items[i]\n\
  \    scanned = scanned + 1\n\
  \    local ok, job = pcall(cjson.decode, raw)\n\
  \    if ok and type(job) == 'table' then\n\
  \      local cls = job['wrapped'] or job['class']\n\
  \      if cls and allowed[cls] and job['jid'] then\n\
  \        redis.call('LREM', KEYS[1], -1, raw)\n\
  \        redis.call('HSET', KEYS[2], job['jid'], raw)\n\
  \        table.insert(batch, raw)\n\
  \        removed = removed + 1\n\
  \      end\n\
  \    end\n\
  \  end\n\
  \  if #items < chunk then break end\n\
  \end\n\
  \return batch"

-- | Exact Redis/Valkey Lua script for capability-aware ZSET promotion (`schedule` and `retry`).
promoteExecutableZSetLua :: ByteString
promoteExecutableZSetLua =
  "local allowed = {}\n\
  \for i = 3, #ARGV do allowed[ARGV[i]] = true end\n\
  \local now_score = tonumber(ARGV[1])\n\
  \local max_batch = tonumber(ARGV[2])\n\
  \local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now_score, 'LIMIT', 0, max_batch * 2)\n\
  \local promoted = {}\n\
  \for i = 1, #due do\n\
  \  if #promoted >= max_batch then break end\n\
  \  local raw = due[i]\n\
  \  local ok, job = pcall(cjson.decode, raw)\n\
  \  if ok and type(job) == 'table' then\n\
  \    local cls = job['wrapped'] or job['class']\n\
  \    if cls and allowed[cls] then\n\
  \      redis.call('ZREM', KEYS[1], raw)\n\
  \      table.insert(promoted, raw)\n\
  \    end\n\
  \  end\n\
  \end\n\
  \return promoted"

--------------------------------------------------------------------------------
-- Redis / Valkey Store State & Dual-Mode Operations
--------------------------------------------------------------------------------

data ZSetEntry = ZSetEntry
  { zsetScore  :: !Double
  , zsetMember :: !ByteString
  } deriving (Show, Eq)

data QueueState = QueueState !(HashSet ByteString) !Int !(Seq ByteString)

emptyQueueState :: QueueState
emptyQueueState = QueueState HS.empty 0 Seq.empty
{-# INLINE emptyQueueState #-}

-- | Atomic Sidekiq-compatible Redis/Valkey state store supporting both
-- fast in-memory STM (`newRedisStore`) and pooled networked Valkey (`newValkeyStore`).
data RedisStore = RedisStore
  { rsNodeId     :: !ByteString
  , rsValkeyPool :: !(Maybe (Pool ValkeyConn))
  , rsQueues     :: !(TVar (HashMap ByteString QueueState))
  , rsWorking    :: !(TVar (HashMap ByteString ByteString))
  , rsScheduleZ  :: !(TVar [ZSetEntry])
  , rsRetryZ     :: !(TVar [ZSetEntry])
  , rsDeadZ      :: !(TVar [ZSetEntry])
  , rsCronLocks  :: !(TVar (HashMap ByteString (ByteString, Double)))
  }

newRedisStore :: ByteString -> IO RedisStore
newRedisStore nodeId =
  RedisStore nodeId Nothing
    <$> newTVarIO HM.empty
    <*> newTVarIO HM.empty
    <*> newTVarIO []
    <*> newTVarIO []
    <*> newTVarIO []
    <*> newTVarIO HM.empty

-- | Connect a `RedisStore` to a live Valkey / Redis server over pooled TCP sockets.
newValkeyStore :: ValkeyConfig -> IO RedisStore
newValkeyStore cfg = do
  caps <- getNumCapabilities
  let nConns        = max 2 (vkPoolSize cfg)
      -- Target ~4 connections per stripe, but never more stripes than
      -- capabilities or connections. This avoids the
      -- "poolMaxResources must not be smaller than numStripes" startup crash
      -- on high-core hosts and prevents 1-2 connection stripes that would
      -- serialize the fetcher/sync/cron/worker threads behind each other.
      targetStripes = max 1 ((nConns + 3) `div` 4)
      nStripes      = max 1 (min nConns (min caps targetStripes))
      timeoutMicros = max 100_000 (vkTimeoutMicros cfg)
      clientName    = "wq:" <> vkNodeId cfg
      poolCfg       = setNumStripes (Just nStripes) $
        defaultPoolConfig
          (openValkeyConn (vkHost cfg) (vkPort cfg) timeoutMicros (vkReadMode cfg) clientName)
          closeValkeyConn
          60.0
          nConns
  pool <- newPool poolCfg
  RedisStore (vkNodeId cfg) (Just pool)
    <$> newTVarIO HM.empty
    <*> newTVarIO HM.empty
    <*> newTVarIO []
    <*> newTVarIO []
    <*> newTVarIO []
    <*> newTVarIO HM.empty

closeRedisStore :: RedisStore -> IO ()
closeRedisStore store =
  for_ (rsValkeyPool store) destroyAllResources

formatQueueKey :: ByteString -> ByteString
formatQueueKey qName
  | "queue:" `BS.isPrefixOf` qName = qName
  | otherwise                      = "queue:" <> qName
{-# INLINE formatQueueKey #-}

-- | Simulate Rails `LPUSH queue:<name> <sidekiq_json>` (pushes to head; oldest is at tail).
pushSidekiqQueueJob :: RedisStore -> ByteString -> ByteString -> IO ()
pushSidekiqQueueJob store queueName rawJson =
  case rsValkeyPool store of
    Just pool -> do
      let qKey = formatQueueKey queueName
      _ <- execValkeyPipeline pool
        [ ["SADD", "queues", queueName]
        , ["LPUSH", qKey, rawJson]
        ]
      pure ()
    Nothing ->
      atomically $ modifyTVar' (rsQueues store) $ \qm ->
        let QueueState allowed skipCnt cur = HM.lookupDefault emptyQueueState queueName qm
         in HM.insert queueName (QueueState allowed skipCnt (cur |> rawJson)) qm
{-# INLINE pushSidekiqQueueJob #-}

-- | Simulate Rails `ZADD schedule <run_at_epoch_sec> <sidekiq_json>`.
pushSidekiqScheduledJob :: RedisStore -> Double -> ByteString -> IO ()
pushSidekiqScheduledJob store !runAtSec rawJson =
  case rsValkeyPool store of
    Just pool -> do
      _ <- execValkeyCmd pool ["ZADD", "schedule", B8.pack (show runAtSec), rawJson]
      pure ()
    Nothing ->
      atomically $ modifyTVar' (rsScheduleZ store) $ \zs ->
        ZSetEntry runAtSec rawJson : zs
{-# INLINE pushSidekiqScheduledJob #-}

-- | Parameters for `claimExecutableBatch`.
data ClaimBatchParams = ClaimBatchParams
  { cbpStore          :: !RedisStore
  , cbpMetrics        :: !Metrics
  , cbpAllowedClasses :: !(HashSet ByteString) -- ^ `registeredClasses` from `Dispatcher`
  , cbpQueueName      :: !ByteString           -- ^ Queue name (e.g. "critical", "default", "low")
  , cbpMaxClaim       :: !Int                  -- ^ Max batch size to claim
  }

-- | Execute capability-aware atomic batch claim on `queue:<name>`.
-- Only pops jobs whose `wrapped` or `class` is in `registeredClasses`.
-- Non-matching (e.g. Ruby Sidekiq) jobs remain untouched in FIFO order!
claimExecutableBatch :: ClaimBatchParams -> IO [ByteString]
claimExecutableBatch !params = do
  let store          = cbpStore params
      metrics        = cbpMetrics params
      allowedClasses = cbpAllowedClasses params
      queueName      = cbpQueueName params
      !maxClaim      = cbpMaxClaim params
  case rsValkeyPool store of
    Just pool -> do
      let qKey       = formatQueueKey queueName
          workingKey = "wq:working:" <> rsNodeId store
          classList  = HS.toList allowedClasses
          cmd        = ["EVAL", claimExecutableBatchLua, "2", qKey, workingKey, B8.pack (show maxClaim)] ++ classList
      reply <- execValkeyCmd pool cmd
      case reply of
        RespArray items ->
          pure [bs | RespBulk (Just bs) <- items]
        _ ->
          pure []
    Nothing -> do
      (claimed, skippedCount) <- atomically $ do
        qm <- readTVar (rsQueues store)
        let QueueState prevAllowed prevSkip qSeq = HM.lookupDefault emptyQueueState queueName qm
            !startSkip = if prevAllowed == allowedClasses then prevSkip else 0
            (alreadySkippedSeq, toScanSeq) = Seq.splitAt startSkip qSeq
            (matched, keptSuffix, newlySkipped) = scanQueueFIFO allowedClasses maxClaim toScanSeq
            !totalSkippedPrefix = startSkip + newlySkipped
            !remaining = alreadySkippedSeq <> keptSuffix
            commitQueueState =
              writeTVar (rsQueues store) $!
                HM.insert queueName (QueueState allowedClasses totalSkippedPrefix remaining) qm
            commitWorkingLeases =
              modifyTVar' (rsWorking store) $ \wm ->
                foldl' (\acc raw -> HM.insert (extractJidKey raw) raw acc) wm matched
            applyClaim
              | null matched && newlySkipped == 0 && prevAllowed == allowedClasses =
                  pure ([], 0)
              | null matched = do
                  commitQueueState
                  pure ([], newlySkipped)
              | otherwise = do
                  commitQueueState
                  commitWorkingLeases
                  pure (matched, newlySkipped)
        applyClaim
      when (skippedCount > 0) $
        incRubySkipped metrics (fromIntegral skippedCount)
      pure claimed
{-# INLINE claimExecutableBatch #-}

scanQueueFIFO
  :: HashSet ByteString
  -> Int
  -> Seq ByteString
  -> ([ByteString], Seq ByteString, Int)
scanQueueFIFO allowed !maxClaim = go [] 0 Seq.empty 0
  where
    go claimedAcc !_ keptAcc !skipped Seq.Empty =
      (reverse claimedAcc, keptAcc, skipped)
    go claimedAcc !claimedCnt keptAcc !skipped (x :<| xs)
      | claimedCnt >= maxClaim =
          (reverse claimedAcc, (keptAcc |> x) <> xs, skipped)
      | otherwise =
          case extractSidekiqClass x of
            Just cls | HS.member cls allowed ->
              go (x : claimedAcc) (claimedCnt + 1) keptAcc skipped xs
            _ ->
              -- Unregistered / Ruby-only job: leave untouched in queue!
              go claimedAcc claimedCnt (keptAcc |> x) (skipped + 1) xs
{-# INLINE scanQueueFIFO #-}

extractJidKey :: ByteString -> ByteString
extractJidKey raw =
  case scanSidekiqJidFast raw of
    Just jid
      | BS.length jid == 24 -> jid
      | BS.length jid > 24  -> BS.take 24 jid
      | otherwise           -> jid <> BS.replicate (24 - BS.length jid) 0x30
    Nothing -> raw
{-# INLINE extractJidKey #-}

-- | Atomically promote due jobs (`score <= nowEpochSec`) from `schedule` and `retry` ZSETs
-- whose `wrapped` or `class` is in `registeredClasses`, leaving Ruby-only jobs untouched.
promoteDueZSetJobs
  :: RedisStore
  -> HashSet ByteString
  -> Double -- ^ Current POSIX timestamp (seconds)
  -> IO [ByteString]
promoteDueZSetJobs store allowedClasses nowSec =
  case rsValkeyPool store of
    Just pool -> do
      let classList  = HS.toList allowedClasses
          scoreBs    = B8.pack (show nowSec)
          workingKey = "wq:working:" <> rsNodeId store
          mkCmd zKey = ["EVAL", promoteExecutableZSetLua, "1", zKey, scoreBs, "64"] ++ classList
      replies <- execValkeyPipeline pool [mkCmd "schedule", mkCmd "retry"]
      let promoted =
            [ bs
            | RespArray items <- replies
            , RespBulk (Just bs) <- items
            ]
      unless (null promoted) $ do
        let leaseCmds =
              [ ["HSET", workingKey, extractJidKey raw, raw]
              | raw <- promoted
              ]
        _ <- execValkeyPipeline pool leaseCmds
        pure ()
      pure promoted
    Nothing ->
      atomically $ do
        schedPromoted <- promoteFromTVar (rsScheduleZ store)
        retryPromoted <- promoteFromTVar (rsRetryZ store)
        let allPromoted = schedPromoted ++ retryPromoted
        modifyTVar' (rsWorking store) $ \wm ->
          foldl' (\acc raw -> HM.insert (extractJidKey raw) raw acc) wm allPromoted
        pure allPromoted
  where
    promoteFromTVar :: TVar [ZSetEntry] -> STM [ByteString]
    promoteFromTVar tvar = do
      entries <- readTVar tvar
      let isExecutableDue (ZSetEntry score raw) =
            score <= nowSec &&
            case extractSidekiqClass raw of
              Just cls -> HS.member cls allowedClasses
              Nothing  -> False
          (dueExec, keep) = partition isExecutableDue entries
      writeTVar tvar keep
      pure (map zsetMember dueExec)

-- | Atomic distributed lock (`SET wq:cron:lock:<job>:<minute> <node_id> NX EX 90`).
acquireCronLock
  :: RedisStore
  -> ByteString -- ^ Lock key
  -> Double     -- ^ Current POSIX timestamp (seconds)
  -> Double     -- ^ TTL (seconds)
  -> IO Bool
acquireCronLock store lockKey nowSec ttlSec =
  case rsValkeyPool store of
    Just pool -> do
      let ttlInt = max 1 (round ttlSec :: Int)
      reply <- execValkeyCmd pool ["SET", lockKey, rsNodeId store, "NX", "EX", B8.pack (show ttlInt)]
      pure (reply == RespStatus "OK")
    Nothing ->
      atomically $ do
        locks <- readTVar (rsCronLocks store)
        case HM.lookup lockKey locks of
          Just (_, expiresAt) | expiresAt > nowSec ->
            pure False
          _ -> do
            writeTVar (rsCronLocks store) (HM.insert lockKey (rsNodeId store, nowSec + ttlSec) locks)
            pure True

getQueueItems :: RedisStore -> ByteString -> IO [ByteString]
getQueueItems store qName =
  case rsValkeyPool store of
    Just pool -> do
      reply <- execValkeyCmd pool ["LRANGE", formatQueueKey qName, "0", "-1"]
      case reply of
        RespArray items -> pure (reverse [bs | RespBulk (Just bs) <- items])
        _               -> pure []
    Nothing -> do
      qm <- readTVarIO (rsQueues store)
      let QueueState _ _ seqItems = HM.lookupDefault emptyQueueState qName qm
      pure $ foldr (:) [] seqItems

getWorkingLeases :: RedisStore -> IO (HashMap ByteString ByteString)
getWorkingLeases store =
  case rsValkeyPool store of
    Just pool -> do
      reply <- execValkeyCmd pool ["HGETALL", "wq:working:" <> rsNodeId store]
      case reply of
        RespArray items -> pure ( HM.fromList (pairUp [bs | RespBulk (Just bs) <- items]) )
        _               -> pure HM.empty
    Nothing ->
      readTVarIO (rsWorking store)
  where
    pairUp (k : v : rest) = (k, v) : pairUp rest
    pairUp _              = []

getRetryZSet :: RedisStore -> IO [ZSetEntry]
getRetryZSet store = getZSetEntries store "retry" (rsRetryZ store)

getDeadZSet :: RedisStore -> IO [ZSetEntry]
getDeadZSet store = getZSetEntries store "dead" (rsDeadZ store)

getZSetEntries :: RedisStore -> ByteString -> TVar [ZSetEntry] -> IO [ZSetEntry]
getZSetEntries store zKey tvar =
  case rsValkeyPool store of
    Just pool -> do
      reply <- execValkeyCmd pool ["ZRANGE", zKey, "0", "-1", "WITHSCORES"]
      case reply of
        RespArray items -> pure (toEntries [bs | RespBulk (Just bs) <- items])
        _               -> pure []
    Nothing ->
      readTVarIO tvar
  where
    toEntries (memberBs : scoreBs : rest) =
      let sc = fromMaybeDouble (B8.unpack scoreBs)
       in ZSetEntry sc memberBs : toEntries rest
    toEntries _ = []
    fromMaybeDouble s = maybe 0.0 id (readMaybe s)

-- | Set a key with an expiration TTL (in seconds) in Valkey (no-op on in-memory store).
setValkeyKeyEx :: RedisStore -> ByteString -> ByteString -> Int -> IO ()
setValkeyKeyEx store key val ttlSecs =
  for_ (rsValkeyPool store) $ \pool -> do
    _ <- execValkeyCmd pool ["SET", key, val, "EX", B8.pack (show (max 1 ttlSecs))]
    pure ()

-- | Get a string key from Valkey (returns `Nothing` on in-memory store).
getValkeyKey :: RedisStore -> ByteString -> IO (Maybe ByteString)
getValkeyKey store key =
  case rsValkeyPool store of
    Just pool -> do
      reply <- execValkeyCmd pool ["GET", key]
      case reply of
        RespBulk mBs -> pure mBs
        _            -> pure Nothing
    Nothing -> pure Nothing

-- | Atomically `INCR` a counter key in Valkey (returns `0` on in-memory store).
incrValkeyCounter :: RedisStore -> ByteString -> IO Int64
incrValkeyCounter store key =
  case rsValkeyPool store of
    Just pool -> do
      reply <- execValkeyCmd pool ["INCR", key]
      case reply of
        RespInt n -> pure n
        _         -> pure 0
    Nothing -> pure 0

--------------------------------------------------------------------------------
-- Asynchronous Pipelined Redis/Valkey Write-Behind Sync Engine
--------------------------------------------------------------------------------

data RedisOp
  = OpAckLease !ByteString
  | OpScheduleRetry !ByteString !Double !ByteString
  | OpSendToDlq !ByteString !Double !ByteString
  | OpRecordLease !ByteString !ByteString
  | OpIncrCounter !ByteString
  | OpSetKeyEx !ByteString !ByteString !Int
  deriving (Show, Eq)

data RedisSyncHandle = RedisSyncHandle
  { rshStore    :: !RedisStore
  , rshOpQueue  :: !(TBQueue RedisOp)
  , rshThreadId :: !(IORef (Maybe ThreadId))
  }

startRedisSyncEngine :: RedisStore -> IO RedisSyncHandle
startRedisSyncEngine store = do
  opQ    <- newTBQueueIO 65_536
  tidRef <- newIORef Nothing
  let hdl = RedisSyncHandle
        { rshStore    = store
        , rshOpQueue  = opQ
        , rshThreadId = tidRef
        }
  tid <- forkIO (redisSyncLoop hdl)
  writeIORef tidRef (Just tid)
  pure hdl

stopRedisSyncEngine :: RedisSyncHandle -> IO ()
stopRedisSyncEngine hdl = do
  flushRedisSyncNow hdl
  mTid <- atomicModifyIORef' (rshThreadId hdl) (Nothing,)
  maybe (pure ()) killThread mTid

redisSyncLoop :: RedisSyncHandle -> IO ()
redisSyncLoop hdl = go
  where
    go = do
      threadDelay 1_000 -- 1ms pipelined batch window
      res <- try (flushRedisSyncNow hdl)
      case res of
        Left ex ->
          case fromException ex :: Maybe SomeAsyncException of
            Just _  -> throwIO ex
            Nothing ->
              hPutStrLn stderr ("[ValkeySync] flush failed (will retry): " <> displayException ex)
        Right () -> pure ()
      go

-- | Drain and apply all pending Redis operations in a single batched STM transaction
-- or a single pipelined TCP round-trip when backed by Valkey.
flushRedisSyncNow :: RedisSyncHandle -> IO ()
flushRedisSyncNow hdl = do
  let store = rshStore hdl
  case rsValkeyPool store of
    Just pool -> do
      ops <- atomically $ flushTBQueue (rshOpQueue hdl)
      unless (null ops) $ do
        let workingKey = "wq:working:" <> rsNodeId store
            cmds       = concatMap (opToValkeyCmds workingKey) ops
        _ <- execValkeyPipeline pool cmds
        pure ()
    Nothing ->
      atomically $ do
        ops <- flushTBQueue (rshOpQueue hdl)
        for_ ops (applyRedisOpSTM store)

opToValkeyCmds :: ByteString -> RedisOp -> [[ByteString]]
opToValkeyCmds workingKey op =
  case op of
    OpAckLease jid ->
      [ ["HDEL", workingKey, jid]
      , ["INCR", "stat:processed"]
      , ["INCR", "stat:processed:haskell"]
      ]
    OpScheduleRetry jid nextRunSec sidekiqJson ->
      [ ["HDEL", workingKey, jid]
      , ["ZADD", "retry", B8.pack (show nextRunSec), sidekiqJson]
      ]
    OpSendToDlq jid failedAtSec sidekiqJson ->
      [ ["HDEL", workingKey, jid]
      , ["ZADD", "dead", B8.pack (show failedAtSec), sidekiqJson]
      , ["INCR", "stat:failed"]
      ]
    OpRecordLease jid rawJson ->
      [ ["HSET", workingKey, jid, rawJson]
      ]
    OpIncrCounter key ->
      [ ["INCR", key]
      ]
    OpSetKeyEx key val ttlSecs ->
      [ ["SET", key, val, "EX", B8.pack (show (max 1 ttlSecs))]
      ]

applyRedisOpSTM :: RedisStore -> RedisOp -> STM ()
applyRedisOpSTM store op =
  case op of
    OpAckLease jid ->
      modifyTVar' (rsWorking store) (HM.delete jid)

    OpScheduleRetry jid nextRunSec sidekiqJson -> do
      modifyTVar' (rsWorking store) (HM.delete jid)
      modifyTVar' (rsRetryZ store) (ZSetEntry nextRunSec sidekiqJson :)

    OpSendToDlq jid failedAtSec sidekiqJson -> do
      modifyTVar' (rsWorking store) (HM.delete jid)
      modifyTVar' (rsDeadZ store) (ZSetEntry failedAtSec sidekiqJson :)

    OpRecordLease jid rawJson ->
      modifyTVar' (rsWorking store) (HM.insert jid rawJson)

    -- In-memory store has no counter/key namespace; these are no-ops,
    -- matching the synchronous `incrValkeyCounter` / `setValkeyKeyEx` behaviour.
    OpIncrCounter _   -> pure ()
    OpSetKeyEx _ _ _  -> pure ()
{-# INLINE applyRedisOpSTM #-}

acknowledgeJobAsync :: RedisSyncHandle -> ByteString -> IO ()
acknowledgeJobAsync hdl jid =
  atomically $ writeTBQueue (rshOpQueue hdl) (OpAckLease jid)
{-# INLINE acknowledgeJobAsync #-}

scheduleRetryAsync :: RedisSyncHandle -> ByteString -> Double -> ByteString -> IO ()
scheduleRetryAsync hdl jid !nextRunSec sidekiqJson =
  atomically $ writeTBQueue (rshOpQueue hdl) (OpScheduleRetry jid nextRunSec sidekiqJson)
{-# INLINE scheduleRetryAsync #-}

sendToDlqAsync :: RedisSyncHandle -> ByteString -> Double -> ByteString -> IO ()
sendToDlqAsync hdl jid !failedAtSec sidekiqJson =
  atomically $ writeTBQueue (rshOpQueue hdl) (OpSendToDlq jid failedAtSec sidekiqJson)
{-# INLINE sendToDlqAsync #-}

recordWorkingLeaseAsync :: RedisSyncHandle -> ByteString -> ByteString -> IO ()
recordWorkingLeaseAsync hdl jid rawJson =
  atomically $ writeTBQueue (rshOpQueue hdl) (OpRecordLease jid rawJson)
{-# INLINE recordWorkingLeaseAsync #-}

-- | Queue an asynchronous @INCR key@ on the pipelined sync engine.
-- Use this on the hot job path instead of the synchronous `incrValkeyCounter`
-- so worker threads never block on a Valkey round trip.
incrementCounterAsync :: RedisSyncHandle -> ByteString -> IO ()
incrementCounterAsync hdl key =
  atomically $ writeTBQueue (rshOpQueue hdl) (OpIncrCounter key)
{-# INLINE incrementCounterAsync #-}

-- | Queue an asynchronous @SET key value EX ttl@ on the pipelined sync engine.
setKeyExAsync :: RedisSyncHandle -> ByteString -> ByteString -> Int -> IO ()
setKeyExAsync hdl key val ttlSecs =
  atomically $ writeTBQueue (rshOpQueue hdl) (OpSetKeyEx key val ttlSecs)
{-# INLINE setKeyExAsync #-}
