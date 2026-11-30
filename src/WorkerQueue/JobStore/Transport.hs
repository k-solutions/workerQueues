{-# LANGUAGE GHC2024            #-}
{-# LANGUAGE BangPatterns       #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedStrings  #-}

-- | Low-level pooled RESP2 transport for Redis/Valkey.
--
-- This module deliberately contains no store/queue semantics: it only knows
-- how to open pooled connections, encode commands, and decode RESP replies.
module WorkerQueue.JobStore.Transport
  ( ValkeyReadMode (..)
  , ValkeyConfig (..)
  , defaultValkeyConfig
  , ValkeyConn
  , RespReply (..)
  , openValkeyConn
  , closeValkeyConn
  , execValkeyCmd
  , execValkeyPipeline
  ) where

import           Control.Exception         (bracketOnError, throwIO)
import           Control.Monad             (replicateM, unless, when)
import           Data.ByteString           (ByteString)
import qualified Data.ByteString           as BS
import qualified Data.ByteString.Builder   as BB
import qualified Data.ByteString.Char8     as B8
import qualified Data.ByteString.Internal  as BSI
import qualified Data.ByteString.Lazy      as BSL
import           Data.IORef                (IORef, newIORef, readIORef,
                                            writeIORef)
import           Data.Int                  (Int64)
import           Data.Pool                 (Pool, withResource)
import           Data.Word                 (Word8)
import           Foreign.ForeignPtr        (ForeignPtr, withForeignPtr)
import           Foreign.Marshal.Utils     (copyBytes, moveBytes)
import           Foreign.Ptr               (plusPtr)
import           Network.Socket            (AddrInfo (..), AddrInfoFlag (..),
                                            Socket, SocketOption (..),
                                            SocketType (..), close, connect,
                                            defaultHints, getAddrInfo,
                                            openSocket, recvBuf,
                                            setSocketOption)
import           Network.Socket.ByteString (recv, sendAll)
import           System.Timeout            (timeout)

--------------------------------------------------------------------------------
-- Pooled Networked Valkey / Redis TCP (RESP2) Client
--------------------------------------------------------------------------------

-- | Read-buffer strategy for a Valkey connection.
-- 'ReadLegacy' uses the old per-recv ByteString + append buffer.
-- 'ReadReusableBuffer' uses a fixed per-connection ForeignPtr buffer.
data ValkeyReadMode
  = ReadLegacy
  | ReadReusableBuffer
  deriving (Show, Eq)

data ValkeyConfig = ValkeyConfig
  { vkHost          :: !String
  , vkPort          :: !Int
  , vkNodeId        :: !ByteString
  , vkPoolSize      :: !Int
  , vkTimeoutMicros :: !Int          -- ^ Hard per-command deadline in microseconds (default 5s)
  , vkReadMode      :: !ValkeyReadMode
  } deriving (Show, Eq)

defaultValkeyConfig :: ByteString -> ValkeyConfig
defaultValkeyConfig nodeId = ValkeyConfig
  { vkHost          = "127.0.0.1"
  , vkPort          = 6379
  , vkNodeId        = nodeId
  , vkPoolSize      = 16
  , vkTimeoutMicros = 5_000_000
  , vkReadMode      = ReadReusableBuffer
  }

-- | Hard upper bound on a single TCP connect attempt to Valkey.
valkeyConnectTimeoutMicros :: Int
valkeyConnectTimeoutMicros = 5_000_000

-- | Size of the fixed, per-connection read buffer. It is allocated once when
-- the socket is opened and reused for every RESP reply, so the hot path no
-- longer allocates a fresh ByteString per @recv@.
valkeyReadBufferSize :: Int
valkeyReadBufferSize = 32 * 1024

data ValkeyReadBuffer
  = LegacyReadBuffer   !(IORef ByteString)
  | ReusableReadBuffer !(ForeignPtr Word8) !(IORef (Int, Int))

data ValkeyConn = ValkeyConn
  { vcSocket        :: !Socket
  , vcReadBuffer    :: !ValkeyReadBuffer
  , vcTimeoutMicros :: !Int
  }

data RespReply
  = RespStatus !ByteString
  | RespError  !ByteString
  | RespInt    !Int64
  | RespBulk   !(Maybe ByteString)
  | RespArray  ![RespReply]
  deriving (Show, Eq)

openValkeyConn :: String -> Int -> Int -> ValkeyReadMode -> ByteString -> IO ValkeyConn
openValkeyConn host port timeoutMicros readMode clientName = do
  let hints = defaultHints { addrFlags = [AI_NUMERICSERV], addrSocketType = Stream }
  addrs <- getAddrInfo (Just hints) (Just host) (Just (show port))
  addr  <- case addrs of
             (a : _) -> pure a
             []      -> ioError (userError ("Unable to resolve Valkey address: " <> host))
  sock <- bracketOnError (openSocket addr) close $ \s -> do
    setSocketOption s NoDelay 1
    setSocketOption s KeepAlive 1
    connected <- timeout valkeyConnectTimeoutMicros (connect s (addrAddress addr))
    case connected of
      Nothing -> ioError (userError ("Timed out connecting to Valkey at " <> host <> ":" <> show port))
      Just () -> pure s
  readBuf <- case readMode of
    ReadLegacy -> LegacyReadBuffer <$> newIORef BS.empty
    ReadReusableBuffer -> do
      fp <- BSI.mallocByteString valkeyReadBufferSize
      st <- newIORef (0, 0)
      pure (ReusableReadBuffer fp st)
  let conn = ValkeyConn
        { vcSocket        = sock
        , vcReadBuffer    = readBuf
        , vcTimeoutMicros = timeoutMicros
        }
  -- Stable client name so connections can be attributed per node:
  --   valkey-cli CLIENT LIST | grep 'name=wq:haskell-wq-node-1'
  withValkeyTimeout timeoutMicros $ do
    sendAll sock (BSL.toStrict (BB.toLazyByteString (encodeRespCmd ["CLIENT", "SETNAME", clientName])))
    _ <- readRespReply conn
    pure ()
  pure conn

-- | Run a Valkey socket action under a hard deadline. GHC sockets are
-- non-blocking, so @SO_RCVTIMEO@/@SO_SNDTIMEO@ are not reliable; an async
-- timeout is the only way to guarantee that a hung server cannot pin a pooled
-- connection forever and eventually starve the pool.
withValkeyTimeout :: Int -> IO a -> IO a
withValkeyTimeout timeoutMicros action
  | timeoutMicros <= 0 = action
  | otherwise = do
      m <- timeout timeoutMicros action
      case m of
        Just a  -> pure a
        Nothing -> throwIO (userError "Valkey command timed out")
{-# INLINE withValkeyTimeout #-}

closeValkeyConn :: ValkeyConn -> IO ()
closeValkeyConn vc = close (vcSocket vc)

encodeRespCmd :: [ByteString] -> BB.Builder
encodeRespCmd args =
  "*" <> BB.intDec (length args) <> "\r\n" <> foldMap encodeBulk args
  where
    encodeBulk bs =
      "$" <> BB.intDec (BS.length bs) <> "\r\n" <> BB.byteString bs <> "\r\n"
{-# INLINE encodeRespCmd #-}

execValkeyCmd :: Pool ValkeyConn -> [ByteString] -> IO RespReply
execValkeyCmd pool cmd = withResource pool $ \vc ->
  withValkeyTimeout (vcTimeoutMicros vc) $ do
    sendAll (vcSocket vc) (BSL.toStrict (BB.toLazyByteString (encodeRespCmd cmd)))
    readRespReply vc

execValkeyPipeline :: Pool ValkeyConn -> [[ByteString]] -> IO [RespReply]
execValkeyPipeline _    []   = pure []
execValkeyPipeline pool cmds = withResource pool $ \vc ->
  withValkeyTimeout (vcTimeoutMicros vc) $ do
    let payload = BSL.toStrict (BB.toLazyByteString (foldMap encodeRespCmd cmds))
    sendAll (vcSocket vc) payload
    replicateM (length cmds) (readRespReply vc)

-- | Zero-copy view over the currently buffered, unconsumed bytes. The view is
-- only valid until the next buffer-mutating call; callers that retain bytes
-- must copy them first.
{-# INLINE bufferedSlice #-}
bufferedSlice :: ForeignPtr Word8 -> Int -> Int -> ByteString
bufferedSlice = BSI.fromForeignPtr

-- | Read more bytes from the socket into the tail of the reusable buffer,
-- compacting unconsumed bytes to the front when the tail is full. Returns
-- 'False' on EOF.
fillReadBuffer :: Socket -> ForeignPtr Word8 -> IORef (Int, Int) -> IO Bool
fillReadBuffer sock fp st = do
  (!start, !end) <- readIORef st
  (!start', !end') <-
    if end == valkeyReadBufferSize && start > 0
      then do
        let !len = end - start
        -- 'moveBytes' (memmove): source and destination overlap.
        when (len > 0) $
          withForeignPtr fp $ \ptr ->
            moveBytes ptr (ptr `plusPtr` start) len
        let !s' = (0 :: Int)
        writeIORef st (s', len)
        pure (s', len)
      else pure (start, end)
  let !free = valkeyReadBufferSize - end'
  if free <= 0
    then pure True -- full; the caller must consume or report an error
    else do
      !n <- withForeignPtr fp $ \ptr ->
              recvBuf sock (ptr `plusPtr` end') free
      if n <= 0
        then pure False
        else do
          let !end'' = end' + n
          writeIORef st (start', end'')
          pure True

readRespLineReusable :: Socket -> ForeignPtr Word8 -> IORef (Int, Int) -> IO ByteString
readRespLineReusable sock fp st = go
  where
    go = do
      (!start, !end) <- readIORef st
      let !len = end - start
          !buf = bufferedSlice fp start len
          (!line, !afterCr) = BS.break (== 0x0D) buf
      case BS.uncons (BS.drop 1 afterCr) of
        Just (0x0A, rest) | not (BS.null afterCr) -> do
          let !consumed = len - BS.length rest
              !start' = start + consumed
          writeIORef st (start', end)
          -- Return a slice (zero-copy). Callers must not retain it across
          -- operations that may compact/fill the buffer.
          pure line
        _
          -- RESP header/status/error lines are tiny; a line that fills the
          -- whole buffer is malformed (or a hostile server), so reject it
          -- rather than accumulating without bound.
          | len >= valkeyReadBufferSize ->
              ioError (userError "Valkey RESP line exceeds read buffer size")
          | otherwise -> do
              ok <- fillReadBuffer sock fp st
              unless ok $
                ioError (userError "Valkey connection closed unexpectedly while reading line")
              go

readRespExactReusable :: Socket -> ForeignPtr Word8 -> IORef (Int, Int) -> Int -> IO ByteString
readRespExactReusable sock fp st !n = go
  where
    !needed = n + 2 -- payload plus trailing CRLF
    go = do
      (!start, !end) <- readIORef st
      let !avail = end - start
      if avail >= needed
        then do
          -- Copy the payload out: the returned ByteString can outlive the
          -- connection's reusable buffer (e.g. a claimed job JSON).
          let !payload = BS.copy (bufferedSlice fp start n)
              !start' = start + needed
          writeIORef st (start', end)
          pure payload
        else if needed > valkeyReadBufferSize
          then readLargeBulk sock fp st n start avail
          else do
            ok <- fillReadBuffer sock fp st
            unless ok $
              ioError (userError "Valkey connection closed unexpectedly while reading bulk string")
            go

-- | Rare path for a bulk string larger than the reusable buffer: read it into
-- a dedicated ByteString of exactly the required size.
readLargeBulk :: Socket -> ForeignPtr Word8 -> IORef (Int, Int) -> Int -> Int -> Int -> IO ByteString
readLargeBulk sock fp st !n !start !avail = do
  let needed = n + 2
  outFp <- BSI.mallocByteString needed
  withForeignPtr outFp $ \dst ->
    withForeignPtr fp $ \src -> do
      when (avail > 0) $ copyBytes dst (src `plusPtr` start) avail
      let loop !off
            | off >= needed = pure ()
            | otherwise = do
                got <- recvBuf sock (dst `plusPtr` off) (needed - off)
                when (got <= 0) $
                  ioError (userError "Valkey connection closed unexpectedly while reading bulk string")
                loop (off + got)
      loop avail
  writeIORef st (0 :: Int, 0 :: Int)
  let !payload = BSI.fromForeignPtr outFp 0 n
  pure payload

-- Legacy read path (pre-reusable-buffer): accumulates into an immutable
-- ByteString per connection. Kept for A/B comparison.
readRespLineLegacy :: Socket -> IORef ByteString -> IO ByteString
readRespLineLegacy sock bufRef = go
  where
    go = do
      buf <- readIORef bufRef
      let (line, afterCr) = BS.break (== 0x0D) buf
      case BS.uncons (BS.drop 1 afterCr) of
        Just (0x0A, rest) | not (BS.null afterCr) -> do
          writeIORef bufRef rest
          pure line
        _ -> do
          chunk <- recv sock 16_384
          when (BS.null chunk) $
            ioError (userError "Valkey connection closed unexpectedly while reading line")
          writeIORef bufRef (buf <> chunk)
          go

readRespExactLegacy :: Socket -> IORef ByteString -> Int -> IO ByteString
readRespExactLegacy sock bufRef !n = go
  where
    needed = n + 2
    go = do
      buf <- readIORef bufRef
      case BS.length buf >= needed of
        True -> do
          writeIORef bufRef (BS.drop needed buf)
          pure (BS.take n buf)
        False -> do
          chunk <- recv sock (max 16_384 (needed - BS.length buf))
          when (BS.null chunk) $
            ioError (userError "Valkey connection closed unexpectedly while reading bulk string")
          writeIORef bufRef (buf <> chunk)
          go

readRespLine :: ValkeyConn -> IO ByteString
readRespLine vc = case vcReadBuffer vc of
  LegacyReadBuffer bufRef  -> readRespLineLegacy (vcSocket vc) bufRef
  ReusableReadBuffer fp st -> readRespLineReusable (vcSocket vc) fp st

readRespExact :: ValkeyConn -> Int -> IO ByteString
readRespExact vc !n = case vcReadBuffer vc of
  LegacyReadBuffer bufRef  -> readRespExactLegacy (vcSocket vc) bufRef n
  ReusableReadBuffer fp st -> readRespExactReusable (vcSocket vc) fp st n

readRespReply :: ValkeyConn -> IO RespReply
readRespReply vc = do
  !line <- readRespLine vc
  case BS.uncons line of
    -- Status/error bytes are retained in the reply, so detach them from the
    -- reusable buffer before it is filled again.
    Just (0x2B, rest) -> pure (RespStatus $! BS.copy rest) -- '+'
    Just (0x2D, rest) -> pure (RespError $! BS.copy rest)  -- '-'
    Just (0x3A, rest) ->                        -- ':'
      let !v = maybe 0 fst (B8.readInt rest)
       in pure $! RespInt (fromIntegral v)
    Just (0x24, rest) ->                        -- '$'
      case B8.readInt rest of
        Just (!len, _) | len >= 0 -> RespBulk . Just <$> readRespExact vc len
        _                         -> pure (RespBulk Nothing)
    Just (0x2A, rest) ->                        -- '*'
      case B8.readInt rest of
        Just (!cnt, _) | cnt > 0 -> RespArray <$> replicateM cnt (readRespReply vc)
        _                        -> pure (RespArray [])
    _ -> pure (RespError $! BS.copy ("Malformed RESP line: " <> line))
