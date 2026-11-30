{-# LANGUAGE DeriveAnyClass     #-}
{-# LANGUAGE GHC2024            #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings  #-}

module Main (main) where

import           Control.Concurrent     (forkIO, killThread, threadDelay)
import           Control.Exception      (SomeAsyncException, bracket,
                                         displayException, fromException, throwIO,
                                         try)
import           Control.Monad          (forever, when)
import           Control.Monad.IO.Class (liftIO)
import           Data.Aeson             (FromJSON, ToJSON, encode, object, (.=))
import qualified Data.ByteString.Char8  as B8
import qualified Data.ByteString.Lazy   as BSL
import           Data.Int               (Int64)
import           Data.IORef             (IORef, atomicModifyIORef', newIORef,
                                         readIORef)
import           Data.Maybe             (fromMaybe)
import           Data.Text              (Text)
import qualified Data.Text              as T
import           Data.Time.Clock        (addUTCTime, getCurrentTime)
import           Data.Time.Clock.POSIX  (getPOSIXTime)
import qualified Database.SQLite.Simple as SQLite
import           GHC.Generics           (Generic)
import           System.Environment     (lookupEnv)
import           System.IO              (BufferMode (..), hSetBuffering, stdout)
import           Text.Printf            (printf)
import           Text.Read              (readMaybe)
import           WorkerQueue            hiding (encode)
import qualified WorkerQueue            as WQ
import qualified WorkerQueue.Cron       as Cron

--------------------------------------------------------------------------------
-- Application Context for the Haskell Worker Node
--------------------------------------------------------------------------------

data NodeCtx = NodeCtx
  { ncNodeId          :: !Text
  , ncStore           :: !WQ.RedisStore
  , ncInvoicesSettled :: !(IORef Int64)
  , ncFraudScored     :: !(IORef Int64)
  , ncLedgerRolledUp  :: !(IORef Int64)
  , ncHeartbeatsSent  :: !(IORef Int64)
  , ncSessionsCleaned :: !(IORef Int64)
  }

incRef :: IORef Int64 -> IO Int64
incRef ref = atomicModifyIORef' ref (\n -> let !n' = n + 1 in (n', n'))
{-# INLINE incRef #-}

--------------------------------------------------------------------------------
-- 1. Sidekiq Task #1: InvoiceSettlementWorker (queue: critical)
--------------------------------------------------------------------------------

data InvoiceSettlementArgs = InvoiceSettlementArgs
  { invoice_id   :: !Int64
  , amount_cents :: !Int64
  , currency     :: !Text
  } deriving (Show, Eq, Generic, FromJSON, ToJSON)

instance WQ.JobPayload InvoiceSettlementArgs where
  jobClassTag _ = "InvoiceSettlementWorker"

handleInvoiceSettlement :: InvoiceSettlementArgs -> WQ.WorkerM NodeCtx ()
handleInvoiceSettlement args = do
  ctx <- getAppContext
  env <- getWorkerEnv
  withSqlite $ \conn ->
    SQLite.execute
      conn
      "INSERT INTO settled_invoices (invoice_id, amount_cents, currency) VALUES (?, ?, ?)"
      (invoice_id args, amount_cents args, currency args)
  tickleLease
  liftIO $ do
    _ <- incRef (ncInvoicesSettled ctx)
    incrementCounterAsync (envRedisSync env) "stat:haskell:InvoiceSettlementWorker"

--------------------------------------------------------------------------------
-- 2. Sidekiq Task #2: FraudRiskScoringWorker (queue: critical)
--------------------------------------------------------------------------------

data FraudRiskArgs = FraudRiskArgs
  { transaction_id :: !Int64
  , account_id     :: !Int64
  , risk_bps       :: !Int64
  } deriving (Show, Eq, Generic, FromJSON, ToJSON)

instance WQ.JobPayload FraudRiskArgs where
  jobClassTag _ = "FraudRiskScoringWorker"

handleFraudRiskScoring :: FraudRiskArgs -> WQ.WorkerM NodeCtx ()
handleFraudRiskScoring !args = do
  ctx <- getAppContext
  env <- getWorkerEnv
  let !_score = (transaction_id args * 31 + account_id args * 17) `rem` max 1 (risk_bps args + 100)
  tickleLease
  liftIO $ do
    _ <- incRef (ncFraudScored ctx)
    incrementCounterAsync (envRedisSync env) "stat:haskell:FraudRiskScoringWorker"

--------------------------------------------------------------------------------
-- 3. Sidekiq Task #3: LedgerBatchRollupWorker (queue: default)
--------------------------------------------------------------------------------

data LedgerRollupArgs = LedgerRollupArgs
  { ledger_id     :: !Int64
  , entries_count :: !Int64
  , region        :: !Text
  } deriving (Show, Eq, Generic, FromJSON, ToJSON)

instance WQ.JobPayload LedgerRollupArgs where
  jobClassTag _ = "LedgerBatchRollupWorker"

handleLedgerBatchRollup :: LedgerRollupArgs -> WQ.WorkerM NodeCtx ()
handleLedgerBatchRollup !args = do
  ctx <- getAppContext
  env <- getWorkerEnv
  withSqlite $ \conn ->
    SQLite.execute
      conn
      "INSERT INTO ledger_rollups (ledger_id, entries_count, region) VALUES (?, ?, ?)"
      (ledger_id args, entries_count args, region args)
  tickleLease
  liftIO $ do
    _ <- incRef (ncLedgerRolledUp ctx)
    incrementCounterAsync (envRedisSync env) "stat:haskell:LedgerBatchRollupWorker"

--------------------------------------------------------------------------------
-- 4. YAML Cron Task #1: HeartbeatCronWorker (queue: critical)
--------------------------------------------------------------------------------

data HeartbeatArgs = HeartbeatArgs
  { cluster_name :: !Text
  , emit_metrics :: !Bool
  } deriving (Show, Eq, Generic, FromJSON, ToJSON)

instance WQ.JobPayload HeartbeatArgs where
  jobClassTag _ = "HeartbeatCronWorker"

handleHeartbeatCron :: HeartbeatArgs -> WQ.WorkerM NodeCtx ()
handleHeartbeatCron args = do
  ctx <- getAppContext
  env <- getWorkerEnv
  liftIO $ do
    hbNum <- incRef (ncHeartbeatsSent ctx)
    snap  <- snapshotMetrics (envMetrics env)
    nowS  <- realToFrac <$> getPOSIXTime :: IO Double
    let hbJson = BSL.toStrict $ encode $ object
          [ "node_id"         .= ncNodeId ctx
          , "cluster"         .= cluster_name args
          , "heartbeat_seq"   .= hbNum
          , "completed_jobs"  .= snapCompleted snap
          , "cron_triggered"  .= snapCronTriggered snap
          , "timestamp_epoch" .= nowS
          ]
        hbKey = "wq:heartbeat:" <> B8.pack (T.unpack (ncNodeId ctx))
    setKeyExAsync (envRedisSync env) hbKey hbJson 120
    incrementCounterAsync (envRedisSync env) "stat:haskell:HeartbeatCronWorker"
    when (emit_metrics args) $
      printf "[Cron Heartbeat #%d] node=%s completed=%d cron=%d\n"
        hbNum (T.unpack (ncNodeId ctx)) (snapCompleted snap) (snapCronTriggered snap)

--------------------------------------------------------------------------------
-- 5. YAML Cron Task #2: StaleSessionCleanupWorker (queue: low)
--------------------------------------------------------------------------------

data SessionCleanupArgs = SessionCleanupArgs
  { max_age_minutes :: !Int64
  } deriving (Show, Eq, Generic, FromJSON, ToJSON)

instance WQ.JobPayload SessionCleanupArgs where
  jobClassTag _ = "StaleSessionCleanupWorker"

handleSessionCleanupCron :: SessionCleanupArgs -> WQ.WorkerM NodeCtx ()
handleSessionCleanupCron !args = do
  ctx <- WQ.getAppContext
  env <- WQ.getWorkerEnv
  let !_cutoff = max_age_minutes args * 60
  liftIO $ do
    _ <- incRef (ncSessionsCleaned ctx)
    incrementCounterAsync (envRedisSync env) "stat:haskell:StaleSessionCleanupWorker"

--------------------------------------------------------------------------------
-- SQLite WAL Schema Initialization & Main Engine Loop
--------------------------------------------------------------------------------

initNodeSqlite :: FilePath -> IO WQ.DbPools
initNodeSqlite dbPath = do
  pool <- WQ.newSqliteWalPool dbPath 60 16
  let pools = WQ.emptyDbPools { WQ.sqlitePool = Just pool }
  WQ.withSqliteConn pools $ \conn -> do
    SQLite.execute_ conn
      "CREATE TABLE IF NOT EXISTS settled_invoices (\
      \  invoice_id INTEGER NOT NULL,\
      \  amount_cents INTEGER NOT NULL,\
      \  currency TEXT NOT NULL\
      \)"
    SQLite.execute_ conn
      "CREATE TABLE IF NOT EXISTS ledger_rollups (\
      \  ledger_id INTEGER NOT NULL,\
      \  entries_count INTEGER NOT NULL,\
      \  region TEXT NOT NULL\
      \)"
  pure pools

main :: IO ()
main = do
  hSetBuffering stdout LineBuffering

  host       <- fromMaybe "127.0.0.1" <$> lookupEnv "VALKEY_HOST"
  port       <- maybe 6379 (fromMaybe 6379 . readMaybe) <$> lookupEnv "VALKEY_PORT"
  nodeIdStr  <- fromMaybe "haskell-wq-node-1" <$> lookupEnv "NODE_ID"
  schedPath  <- fromMaybe "e2e-compose/config/schedule.yml" <$> lookupEnv "SCHEDULE_PATH"
  cronTickMs <- maybe 2_000 (fromMaybe 2_000 . readMaybe) <$> lookupEnv "CRON_TICK_MS"
  runSecs    <- maybe 0 (fromMaybe 0 . readMaybe) <$> lookupEnv "RUN_DURATION_SECS"
  sqlitePath <- fromMaybe "/tmp/workerQueues_valkey_node.sqlite3" <$> lookupEnv "SQLITE_PATH"
  readModeStr <- fromMaybe "reusable" <$> lookupEnv "WQ_VALKEY_READ_MODE"
  let readMode = case readModeStr of
        "legacy"   -> WQ.ReadLegacy
        "reusable" -> WQ.ReadReusableBuffer
        _          -> WQ.ReadReusableBuffer

  let nodeIdBs = B8.pack nodeIdStr
      vkCfg = (WQ.defaultValkeyConfig nodeIdBs)
        { WQ.vkHost     = host
        , WQ.vkPort     = port
        , WQ.vkPoolSize = 24
        , WQ.vkReadMode = readMode
        }

  printf "================================================================================\n"
  printf "  workerQueues Valkey Worker Node Starting (%s)\n" nodeIdStr
  printf "  Valkey Endpoint: %s:%d | Schedule: %s\n" host port schedPath
  printf "================================================================================\n"

  store   <- WQ.newValkeyStore vkCfg
  pools   <- initNodeSqlite sqlitePath
  logger  <- WQ.newStderrLogger WQ.LevelInfo
  metrics <- WQ.newMetrics

  invRef  <- newIORef 0
  frdRef  <- newIORef 0
  ldgRef  <- newIORef 0
  hbRef   <- newIORef 0
  clnRef  <- newIORef 0

  let nctx = NodeCtx
        { ncNodeId          = T.pack nodeIdStr
        , ncStore           = store
        , ncInvoicesSettled = invRef
        , ncFraudScored     = frdRef
        , ncLedgerRolledUp  = ldgRef
        , ncHeartbeatsSent  = hbRef
        , ncSessionsCleaned = clnRef
        }

  -- Register ONLY the 3 Haskell Sidekiq workers + 2 Cron workers
  -- (Leaving ActionMailer::MailDeliveryJob, ActiveStorage::AnalyzeJob, and
  --  WebhookNotificationWorker untouched in Valkey for Ruby Sidekiq!)
  let disp = newDispatcher
        [ WQ.registerWorker handleInvoiceSettlement
        , WQ.registerWorker handleFraudRiskScoring
        , WQ.registerWorker handleLedgerBatchRollup
        , WQ.registerWorker handleHeartbeatCron
        , WQ.registerWorker handleSessionCleanupCron
        ]

  eSched <- Cron.loadScheduleFile schedPath
  executableSpecs <- case eSched of
    Left err -> do
      printf "[Cron] Warning: could not load %s (%s)\n" schedPath err
      pure []
    Right schedFile -> do
      let (execSpecs, skippedRuby) = Cron.validateCapabilities (WQ.dispClassSet disp) schedFile
      printf "[Cron] Validated %d executable cron jobs (skipped Ruby-only cron jobs: %s)\n"
        (length execSpecs) (show skippedRuby)
      pure execSpecs

  let engineCfg = WQ.defaultEngineConfig
        { WQ.cfgWorkerCount        = 16
        , WQ.cfgJsonWorkerCount    = 4
        , WQ.cfgFetchBatchSize     = 128
        , WQ.cfgPollIntervalMicros = 5_000
        }
      params = WQ.EngineParams
        { epConfig     = engineCfg
        , epRedisStore = store
        , epDbPools    = pools
        , epLogger     = logger
        , epMetrics    = metrics
        , epAppContext = nctx
        , epDispatcher = disp
        }

  withWorkerEngine params $ do
    wEnv <- WQ.askWorkerEnv
    liftIO $ do
      let cronEnv = Cron.fromWorkerEnv executableSpecs wEnv
      baseUtc <- getCurrentTime
      tickRef <- newIORef (0 :: Int)

      -- Background Cron Ticker advancing simulated minute buckets so recurring
      -- heartbeats & session cleanups fire deterministically during the benchmark
      bracket
        (forkIO $ forever $ do
          idx <- atomicModifyIORef' tickRef (\n -> (n + 1, n))
          let simTime = addUTCTime (fromIntegral (idx * 60)) baseUtc
          -- A Valkey timeout must not kill the cron ticker: log and continue
          -- so subsequent minutes still fire.
          res <- try (Cron.runCronM cronEnv (Cron.executeTick simTime))
          case res of
            Left ex ->
              case fromException ex :: Maybe SomeAsyncException of
                Just _  -> throwIO ex
                Nothing -> printf "[Cron] tick failed (will retry): %s\n" (displayException ex)
            Right _ -> pure ()
          threadDelay (cronTickMs * 1_000)
        )
        killThread
        $ \_ -> do
          let reportLoop elapsedSecs = do
                threadDelay 2_000_000
                inv <- readIORef invRef
                frd <- readIORef frdRef
                ldg <- readIORef ldgRef
                hb  <- readIORef hbRef
                cln <- readIORef clnRef
                snap <- snapshotMetrics metrics
                cStats <- getDispatcherCacheStats disp
                printf "[Haskell %s @ %ds] total=%d (Invoice=%d Fraud=%d Ledger=%d | Cron HB=%d Clean=%d) Cache(E=%d T=%d M=%d)\n"
                  nodeIdStr elapsedSecs (snapCompleted snap) inv frd ldg hb cln
                  (jcsExactHits cStats) (jcsTemplateHits cStats) (jcsMisses cStats)
                if runSecs > 0 && elapsedSecs >= runSecs
                  then pure ()
                  else reportLoop (elapsedSecs + 2)
          reportLoop 2
    flushEngineRedisSync

  closeDbPools pools
  closeRedisStore store
  putStrLn "[Haskell Node] Clean shutdown complete."
