from __future__ import annotations

import os
import tarfile
import time
from io import DEFAULT_BUFFER_SIZE, BufferedReader, RawIOBase
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Event
from pathlib import Path
from queue import Empty
from typing import Generator, Optional, Any, cast, IO

import logging
import logging.handlers
from pathlib import Path

# Set up logging for the worker process
def setup_worker_logging() -> logging.Logger:
    """Set up logging for the tar worker process."""
    # Use current working directory for logs to avoid permission issues
    log_dir = Path.cwd() / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    
    # Create a dedicated logger for this process
    logger = logging.getLogger("stream_worker")
    logger.setLevel(logging.DEBUG)
    
    # Clear any existing handlers
    logger.handlers.clear()
    
    # File handler for worker-specific logs
    handler = logging.handlers.RotatingFileHandler(
        log_dir / f"tar_worker_pid_{os.getpid()}.log",
        maxBytes=10*1024*1024,
        backupCount=2
    )
    handler.setLevel(logging.DEBUG)
    
    formatter = logging.Formatter(
        '%(asctime)s.%(msecs)03d [%(levelname)s] PID:%(process)d - %(funcName)s:%(lineno)d - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    handler.setFormatter(formatter)
    
    logger.addHandler(handler)
    
    # Also add console handler for critical messages
    console = logging.StreamHandler()
    console.setLevel(logging.WARNING)
    console.setFormatter(formatter)
    logger.addHandler(console)
    
    return logger

log = logging.getLogger(__name__)

# Global variables for the worker process
stop_event: Optional[Event] = None
queue: Optional[Queue[bytes]] = None
response_queue: Optional[Queue[str]] = None


def initializer_worker(event: Event, task_queue: Queue[bytes], resp_queue: Queue[str] = None) -> None:
    # Set up logging for this worker process
    global log
    log = setup_worker_logging()
    
    log.info("Initializing tar worker process - PID: %s", os.getpid())
    log.debug("Queue object: %s", task_queue)
    
    global stop_event
    global queue
    global response_queue

    stop_event = event
    queue = task_queue
    response_queue = resp_queue
    
    log.info("Tar worker process initialized successfully - PID: %s", os.getpid())


class GeneratorStream(RawIOBase):
    def __init__(self, generator: Generator[bytes]):
        self.generator = generator
        self.leftover: bytes | None = None
        self.total_consumed = 0  # Track total data consumed

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        try:
            buf_len = len(buffer)
            chunk = self.leftover or next(self.generator)
            output, self.leftover = chunk[:buf_len], chunk[buf_len:] or None
            out_len = len(output)
            buffer[:out_len] = output
            
            # Track total consumed
            self.total_consumed += out_len
            
            # Track total read for final summary (legacy)
            if hasattr(self, '_total_read'):
                self._total_read += out_len
            else:
                self._total_read = out_len

            return out_len
        except StopIteration:
            if hasattr(self, '_total_read'):
                log.info(f"📊 GeneratorStream: Total bytes read: {self._total_read/1024**2:.1f}MB")
            return 0


def handle_tar_stream(dest_path: Path) -> None:
    no_data_timeout_s = 300  # 5 minutes - much longer timeout for chunked downloads

    # Global variables to track data state
    total_data_available = 0
    last_completion_signal_bytes = 0
    completion_signal_threshold = 1024 * 1024 * 1024  # Send completion signal every 1GB (per complete part)

    def generator_to_stream(
        generator: Generator[bytes, None, None],
        buffer_size: int = DEFAULT_BUFFER_SIZE,
    ) -> BufferedReader:
        gen_stream = GeneratorStream(generator)
        return BufferedReader(gen_stream, buffer_size=buffer_size), gen_stream

    def gen() -> Generator[bytes, None, None]:
        nonlocal total_data_available
        counter = 0
        parts_received = 0
        last_part_time = time.time()
        
        while stop_event is not None and not stop_event.is_set():
            try:
                chunk = queue.get(timeout=0.1) if queue is not None else b""
                if counter:
                    # is it faster to just set counter on each iter?
                    counter = 0
            except Empty:
                counter += 1
                if counter / 10 >= no_data_timeout_s:
                    log.warning(
                        "No data for: %s seconds, ending stream",
                        no_data_timeout_s,
                    )
                    log.info("Tar worker %d - timeout after %ds, received %d parts total", 
                           os.getpid(), no_data_timeout_s, parts_received)
                    if stop_event is not None:
                        stop_event.set()
            else:
                # queue.task_done()

                if not chunk:
                    log.info("Tar worker %d - received empty part (end signal), stopping after %d parts",
                           os.getpid(), parts_received)
                    break

                parts_received += 1
                chunk_size = len(chunk)
                total_data_available += chunk_size
                
                # Track timing gaps between parts
                current_part_time = time.time()
                time_since_last_part = current_part_time - last_part_time
                
                if time_since_last_part > 1.0:  # Log gaps > 1 second
                    log.info("Tar worker %d - received part %d, size: %d bytes (total: %d bytes received) - GAP: %.3fs since last part",
                            os.getpid(), parts_received - 1, chunk_size, total_data_available, time_since_last_part)
                else:
                    log.info("Tar worker %d - received part %d, size: %d bytes (total: %d bytes received)",
                            os.getpid(), parts_received - 1, chunk_size, total_data_available)
                
                last_part_time = current_part_time
                
                # Debug: Check if data is gzip compressed
                if parts_received == 1:  # Only check first part
                    first_bytes = chunk[:10] if len(chunk) >= 10 else chunk
                    hex_bytes = ' '.join(f'{b:02x}' for b in first_bytes)
                    log.info("🔍 First 10 bytes of part data: %s", hex_bytes)
                    if len(chunk) >= 2 and chunk[0] == 0x1f and chunk[1] == 0x8b:
                        log.info("✅ Data appears to be GZIP compressed (magic bytes: 1f 8b)")
                        
                        # Test GZIP decompression to see if data is valid
                        try:
                            import gzip
                            import io
                            
                            # Try to decompress first few KB to test validity
                            test_data = chunk[:1024*1024]  # First 1MB
                            with gzip.open(io.BytesIO(test_data), 'rb') as gz:
                                decompressed_sample = gz.read(1024)  # Read first 1KB
                                log.info("✅ GZIP test decompression successful: %d bytes -> %d bytes", 
                                        len(test_data), len(decompressed_sample))
                        except Exception as e:
                            log.error("❌ GZIP test decompression FAILED: %s", e)
                            log.error("❌ This suggests the GZIP data might be corrupted or incomplete")
                    else:
                        log.warning("⚠️  Data does NOT appear to be GZIP compressed")
                
                # Break large chunk into smaller streaming chunks
                # Don't yield 1GB at once - break into manageable pieces
                stream_chunk_size = 8 * 1024 * 1024  # 8MB chunks
                offset = 0
                while offset < len(chunk):
                    piece = chunk[offset:offset + stream_chunk_size]
                    yield piece
                    offset += stream_chunk_size
                    # Only log every 64MB to avoid spam
                    if offset % (64 * 1024 * 1024) == 0:
                        log.debug("Yielded %d bytes (offset %d/%d)", len(piece), offset, len(chunk))
                
                # Free the chunk buffer after streaming all pieces
                del chunk
                
                # Don't end the generator after one part - continue to get more parts
                # This allows files that span multiple parts to be processed correctly

    # SIXTEEN_MB = 16777216  # 2^24 = 16M
    # POSIX_FADV_DONTNEED = os.POSIX_FADV_DONTNEED

    # posix_fadvise = os.posix_fadvise
    # fdatasync = os.fdatasync
    os_write = os.write
    os_open = os.open
    os_close = os.close

    # have removed the data sync, to see how that affects load
    def handle(name: str, data: bytes) -> None:
        # errors
        dest = dest_path / name
        fd = -1

        try:
            fd = os_open(dest, os.O_CREAT | os.O_WRONLY, mode=0o600)
            # could probably os.chown here

            # data = buf.read()
            # size = len(data)
            os_write(fd, data)

            # This is opinionated. It will ultimately make the transfer
            # slower. However, often the nodes transferring to / from
            # will be on the same hypervisor. For our use case, when tar reads / writes
            # the files, the os caches them. On a single server, while it doesn't really make
            # sense for the os to cache files that tar has read, it doesn't really matter. However,
            # it puts a lot of memory pressure on the underlying hypervisor. On the
            # nodejs writing end, the entire 41Gb chain ends up in the os fs cache.
            # It would probably make sense to sync / flush during the stream to avoid this.

            # the small files don't get synced immediately, which invalidates
            # the following fadvise call, so we sync those.
            # if size < SIXTEEN_MB:
            # fdatasync(fd)

            # # was using hasattr(os, "posix_fadvise"), but just assume unix
            # posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED)
        finally:
            if fd != -1:
                os_close(fd)

    # We cast this from BufferedReader to IO to keep mypy / pylance happy
    buffered_reader, gen_stream = generator_to_stream(gen(), buffer_size=65535 * 4)
    stream = cast(IO[bytes], buffered_reader)

    try:
        log.info("About to open tar stream for extraction to %s", dest_path)
        
        # Stream is new in 3.13 - however it hasn't been updated yet in typeshed
        with tarfile.open(fileobj=stream, mode="r|*", stream=True) as tar:  # type: ignore[call-overload]
            log.info("Successfully opened tar stream")
            
            extractfile = tar.extractfile
            makedirs = os.makedirs
            files_extracted = 0
            last_member_time = time.time()
            total_bytes_extracted = 0
            
            log.info("🚀 Starting to iterate through tar members...")
            
            for member in tar:
                member_start_time = time.time()
                
                # Log data availability for debugging (but don't block)
                data_consumed = gen_stream.total_consumed
                remaining_data = total_data_available - data_consumed
                if member.size > 10 * 1024 * 1024:  # Only log for files > 10MB
                    log.info(f"📊 Member {member.name}: size={member.size/1024**2:.1f}MB, consumed={data_consumed/1024**2:.1f}MB, received={total_data_available/1024**2:.1f}MB, remaining={remaining_data/1024**2:.1f}MB")
                
                # Don't block here - let the natural tar streaming and generator handle the flow
                # If more data is needed, the generator will wait for it naturally
                
                if member.isdir():
                    try:
                        makedirs(dest_path / member.name, exist_ok=True)
                        log.info(f"📁 Created directory: {member.name}")
                    except OSError:
                        log.exception("Failed to create directory: %s", dest_path / member.name)
                        if stop_event is not None:
                            stop_event.set()
                        return
                    continue

                # this is cpu bound (hence the process pool executor)
                file_buf = extractfile(member)
                if file_buf is None:
                    log.warning("Skipping %s (extractfile returned None)", member.name)
                    continue

                # Extract file (only log for larger files to reduce spam)
                if member.size > 10 * 1024 * 1024:  # Only log files > 10MB
                    log.info(f"📖 Extracting large file: {member.name} ({member.size} bytes)")
                
                # Extract file data
                try:
                    read_start_time = time.time()
                    file_data = file_buf.read()
                    read_time = time.time() - read_start_time
                    
                    if member.size > 1024 * 1024:  # Log timing for files > 1MB
                        read_rate = len(file_data) / (1024 * 1024) / read_time if read_time > 0 else 0
                        log.debug(f"📖 Read {len(file_data)} bytes for {member.name} - read_time={read_time:.3f}s, rate={read_rate:.1f}MB/s")
                    else:
                        log.debug(f"📖 Read {len(file_data)} bytes for {member.name}")
                    
                    # Verify we got the expected amount
                    if len(file_data) != member.size:
                        log.warning(f"⚠️  Size mismatch for {member.name}: expected {member.size} bytes, got {len(file_data)} bytes")
                        
                except Exception as e:
                    log.error(f"❌ Error reading file data for {member.name}: {e}")
                    raise
                        
                # Write file to disk
                try:
                    file_start_time = time.time()
                    handle(member.name, file_data)
                    file_extract_time = time.time() - file_start_time
                    files_extracted += 1
                    total_bytes_extracted += len(file_data)
                    
                    # Calculate performance metrics
                    current_time = time.time()
                    total_member_time = current_time - member_start_time
                    time_since_last = current_time - last_member_time
                    
                    if member.size > 1024 * 1024:  # Log performance for files > 1MB
                        extract_rate = len(file_data) / (1024 * 1024) / file_extract_time if file_extract_time > 0 else 0
                        overall_rate = len(file_data) / (1024 * 1024) / total_member_time if total_member_time > 0 else 0
                        log.info(f"📄 Extracted file: {member.name} ({len(file_data)} bytes) - "
                                f"total_time={total_member_time:.3f}s, write_time={file_extract_time:.3f}s, "
                                f"overall_rate={overall_rate:.1f}MB/s, gap_since_last={time_since_last:.3f}s")
                    else:
                        log.info(f"📄 Extracted file: {member.name} ({len(file_data)} bytes)")
                    
                    last_member_time = current_time
                    
                    # Explicitly free memory after writing file to disk
                    del file_data
                    
                    # Send completion signal every 1GB of processed data (per complete part)
                    bytes_processed_since_last_signal = gen_stream.total_consumed - last_completion_signal_bytes
                    if bytes_processed_since_last_signal >= completion_signal_threshold:
                        if response_queue is not None:
                            # Send completion signal for exactly 1GB (the size of one compressed part)
                            part_size = 1024 * 1024 * 1024  # 1GB
                            completion_msg = f"release_memory:{part_size}"
                            response_queue.put(completion_msg)
                            log.info(f"📊 Sent completion signal to release {part_size/1024**2:.1f}MB (total processed: {gen_stream.total_consumed/1024**2:.1f}MB)")
                            last_completion_signal_bytes += part_size
                    
                except Exception as e:
                    log.error(f"❌ Error writing {member.name}: {e}")
                    raise
                finally:
                    file_buf.close()
                    # Explicitly release buffer object reference
                    del file_buf

            # Calculate overall extraction performance
            total_extraction_time = time.time() - (last_member_time - time_since_last if 'time_since_last' in locals() else 0)
            if total_extraction_time > 0 and total_bytes_extracted > 0:
                avg_extraction_rate = (total_bytes_extracted / (1024 * 1024)) / total_extraction_time
                log.info("🏁 Finished processing tar stream: %d files, %.1f MB total, %.1f MB/s avg rate", 
                        files_extracted, total_bytes_extracted / (1024 * 1024), avg_extraction_rate)
            else:
                log.info("🏁 Finished processing tar stream, extracted %d files", files_extracted)
            
            # Send final completion signal for any remaining data
            if response_queue is not None:
                remaining_bytes = gen_stream.total_consumed - last_completion_signal_bytes
                
                # Handle complete 1GB parts first
                if remaining_bytes >= completion_signal_threshold:
                    complete_parts_remaining = remaining_bytes // completion_signal_threshold
                    bytes_to_release = complete_parts_remaining * completion_signal_threshold
                    completion_msg = f"release_memory:{bytes_to_release}"
                    response_queue.put(completion_msg)
                    log.info("Tar worker %d - sent completion signal to release %d bytes for %d complete parts", 
                           os.getpid(), bytes_to_release, complete_parts_remaining)
                    remaining_bytes = remaining_bytes % completion_signal_threshold
                
                # Handle final partial part (e.g., part 34 which is only 77MB)
                if remaining_bytes > 0:
                    completion_msg = f"release_memory:{remaining_bytes}"
                    response_queue.put(completion_msg)
                    log.info("Tar worker %d - sent final partial part completion signal to release %d bytes", 
                           os.getpid(), remaining_bytes)
                
                # Send final "all done" signal
                response_queue.put("tar_extraction_complete")
                log.info("Tar worker %d - sent final 'all done' signal (%d files extracted)", os.getpid(), files_extracted)

    except tarfile.ReadError as e:
        log.warning("Tarfile ReadError: %s", e)
        log.warning("Tarfile stream ended... cleaning up")

        if stop_event is not None and not stop_event.is_set():
            log.warning("Tarfile read error... notifying other end")
            stop_event.set()

        log.info("Queue length: %s", queue.qsize() if queue is not None else 0)
        # We have to do this otherwise there is a QueueFeederThread that never
        # gets closed.

        # See https://github.com/python/cpython/issues/87302

        while queue is not None:
            try:
                queue.get(timeout=0.05)
            except Empty:
                pass

                size = queue.qsize()

                log.info("Queue length: %s", size)

                if not size:
                    break
