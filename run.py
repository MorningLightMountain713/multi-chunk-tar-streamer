import asyncio
from pathlib import Path
from chunked_streamer import (
    ChunkedStreamer,
    StreamerConfig,
    StreamerStatus,
)
from logging_config import setup_logging

# Set up logging
logger = setup_logging()


async def download_bootstrap():
    logger.info("Starting download_bootstrap")
    
    # Configure the streamer
    config = StreamerConfig(
        max_memory_usage_mb=4000,  # 4GB memory limit (HARD REQUIREMENT)
        max_concurrent_downloads=3,  # Reduced concurrent downloads to save memory
        chunk_size_mib=128,  # 128MiB chunks (8 chunks per 1GiB part)
    )
    
    logger.info(f"Configuration: memory={config.max_memory_usage_mb}MB, "
                f"concurrent={config.max_concurrent_downloads}, "
                f"chunk_size={config.chunk_size_mib}MiB")

    # Initialize the streamer
    logger.info("Creating ChunkedStreamer instance")
    streamer = ChunkedStreamer(config)
    logger.info("Initializing streamer components")
    success = await streamer.initialize_components()
    logger.info(f"Component initialization: {'SUCCESS' if success else 'FAILED'}")

    if not success:
        raise RuntimeError("Failed to initialize chunked streamer components")

    try:
        # Download and extract
        logger.info("Starting stream_tar_to_filesystem")
        final_stats = await streamer.stream_tar_to_filesystem(
            bootstrap_url="https://cdn-ng.runonflux.io/fluxd/api/bootstraps",
            file_server_url="https://cdn-ng.runonflux.io/",
            dest_path=Path("/dat/chain"),
        )

        # Check results
        if final_stats.status == StreamerStatus.COMPLETED:
            print(
                f"✅ Success! Downloaded {final_stats.downloaded_chunks} chunks"
            )
            print(f"📊 Progress: {final_stats.progress_percent:.1f}%")
            print(f"⚡ Speed: {final_stats.download_speed_mbps:.1f} Mbps")
        else:
            print(f"❌ Failed with status: {final_stats.status.name}")
            print(f"💥 Failed chunks: {final_stats.failed_chunks}")

    finally:
        await streamer.shutdown()


# Run the download
if __name__ == '__main__':
    asyncio.run(download_bootstrap())

