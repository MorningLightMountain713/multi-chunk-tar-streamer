#!/bin/bash

set -euo pipefail

# Configuration
API_URL="https://cdn-ng.runonflux.io/fluxd/api/bootstraps"
BASE_DOWNLOAD_URL="https://cdn-ng.runonflux.io"
MAX_CONCURRENT_DOWNLOADS=2
MAX_RETRIES=2
TEMP_DIR=""
TARGET_DIR=""
CLEANUP_ON_EXIT=1

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Global variable for cleanup control
CLEANUP_IN_PROGRESS=0
EXIT_CODE=0

# Function to print colored messages
log_error() {
    echo -e "${RED}[ERROR]${NC} $1" >&2
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_info() {
    echo -e "[INFO] $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

# Cleanup function
cleanup() {
    if [ "$CLEANUP_IN_PROGRESS" -eq 1 ]; then
        return
    fi
    CLEANUP_IN_PROGRESS=1

    # Kill any background processes
    jobs -p 2>/dev/null | xargs -r kill 2>/dev/null || true

    if [ "$CLEANUP_ON_EXIT" -eq 1 ] && [ -n "$TEMP_DIR" ] && [ -d "$TEMP_DIR" ]; then
        log_info "Cleaning up temporary directory: $TEMP_DIR"
        rm -rf "$TEMP_DIR"
    fi

    exit $EXIT_CODE
}

# Signal handler for interrupts
interrupt_handler() {
    log_warning "Interrupted by user"
    EXIT_CODE=130
    cleanup
}

# Set up trap for cleanup and interrupts
trap cleanup EXIT
trap interrupt_handler INT TERM

# Function to show usage
usage() {
    cat << EOF
Usage: $0 [-h] [-k] [-c N] TARGET_DIRECTORY

Download and extract Flux bootstrap files.

Arguments:
  TARGET_DIRECTORY    Directory where bootstrap files will be extracted

Options:
  -h                  Show this help message
  -k                  Keep downloaded parts after extraction (default: delete)
  -c N                Number of concurrent downloads (1-4, default: 2)
  -u URL              Override API URL (default: $API_URL)
  -b URL              Override base download URL (default: $BASE_DOWNLOAD_URL)

Examples:
  $0 /opt/flux/bootstrap
  $0 -k /opt/flux/bootstrap      # Keep downloaded parts
  $0 -c 4 /opt/flux/bootstrap    # Use 4 concurrent downloads

EOF
    exit 0
}

# Parse command line arguments
KEEP_PARTS=0

while getopts "hkc:u:b:" opt; do
    case $opt in
        h)
            usage
            ;;
        k)
            KEEP_PARTS=1
            CLEANUP_ON_EXIT=0
            ;;
        c)
            if [[ "$OPTARG" =~ ^[1-4]$ ]]; then
                MAX_CONCURRENT_DOWNLOADS="$OPTARG"
            else
                log_error "Concurrent downloads must be between 1 and 4"
                usage
            fi
            ;;
        u)
            API_URL="$OPTARG"
            ;;
        b)
            BASE_DOWNLOAD_URL="$OPTARG"
            ;;
        \?)
            log_error "Invalid option: -$OPTARG"
            usage
            ;;
    esac
done

shift $((OPTIND-1))

# Check for required argument
if [ $# -ne 1 ]; then
    log_error "Target directory is required"
    usage
fi

TARGET_DIR="$1"

# Validate target directory
if [ ! -d "$TARGET_DIR" ]; then
    log_info "Creating target directory: $TARGET_DIR"
    mkdir -p "$TARGET_DIR" 2>/dev/null || {
        log_error "Failed to create target directory: $TARGET_DIR"
        log_error "Check that you have permissions to create this directory"
        exit 1
    }
fi

# Check write permissions
if [ ! -w "$TARGET_DIR" ]; then
    log_error "No write permission for target directory: $TARGET_DIR"
    log_error "Please check directory permissions or run with appropriate privileges"
    exit 1
fi

# Check if we can actually create files in the directory
touch "${TARGET_DIR}/.test_write_permission" 2>/dev/null || {
    log_error "Cannot write to target directory: $TARGET_DIR"
    log_error "Please check disk space and permissions"
    exit 1
}
rm -f "${TARGET_DIR}/.test_write_permission"

# Check required commands
for cmd in curl jq sha256sum tar gzip mkfifo; do
    if ! command -v $cmd &> /dev/null; then
        log_error "Required command '$cmd' not found. Please install it first."
        exit 1
    fi
done

# Check if pigz is available (optional but recommended for faster decompression)
if command -v pigz &> /dev/null; then
    log_info "Found pigz - will use for faster decompression"
fi

# Function to calculate SHA256
calculate_sha256() {
    local file="$1"
    sha256sum "$file" | cut -d' ' -f1
}

# Function to create a progress bar
make_progress_bar() {
    local current="$1"
    local total="$2"
    local width="${3:-30}"

    if [ "$total" -eq 0 ]; then
        printf "[%*s]" "$width" "" | tr ' ' '-'
        return
    fi

    local percent=$((current * 100 / total))
    local filled=$((width * current / total))
    [ "$filled" -gt "$width" ] && filled=$width

    local bar=""
    local i
    for ((i=0; i<filled; i++)); do
        bar="${bar}="
    done
    for ((i=filled; i<width; i++)); do
        bar="${bar}-"
    done

    printf "[%s] %3d%%" "$bar" "$percent"
}

# Progress monitor function that runs in background
progress_monitor() {
    local temp_dir="$1"
    shift
    local parts_array=("$@")

    local total_size=0
    for part in "${parts_array[@]}"; do
        local part_size=$(echo "$part" | jq -r '.bytes')
        total_size=$((total_size + part_size))
    done

    local cumulative_downloaded=0
    local prev_downloaded=0
    local start_time=$(date +%s)

    # Track sizes of each part for proper accumulation
    local -a part_sizes=()
    local -a part_last_size=()
    for i in "${!parts_array[@]}"; do
        part_sizes[$i]=$(echo "${parts_array[$i]}" | jq -r '.bytes')
        part_last_size[$i]=0
    done

    while true; do
        local current_total=0
        local any_active=0
        local all_done=1
        local active_parts=()
        local current_time=$(date +%s)

        # Calculate totals and find active parts
        for i in "${!parts_array[@]}"; do
            local part="${parts_array[$i]}"
            local filename=$(basename $(echo "$part" | jq -r '.path'))
            local part_file="${temp_dir}/${filename}"
            local part_num=$(echo "$filename" | sed 's/.*_\([0-9]*\)\.part/\1/')
            local part_size=${part_sizes[$i]}

            local current_size=0

            if [ -f "${part_file}.done" ]; then
                current_size=$part_size
            elif [ -f "${part_file}.failed" ]; then
                all_done=0
                active_parts+=("P$((part_num + 1)):FAIL")
            elif [ -f "$part_file" ]; then
                current_size=$(stat -f%z "$part_file" 2>/dev/null || stat -c%s "$part_file" 2>/dev/null || echo 0)
                if [ "$current_size" -gt 0 ]; then
                    any_active=1
                    all_done=0
                    local percent=$((current_size * 100 / part_size))
                    active_parts+=("P$((part_num + 1)):${percent}%")
                fi
            else
                # If file doesn't exist but we had tracked size before, keep that size
                current_size=${part_last_size[$i]}
                if [ "$current_size" -lt "$part_size" ]; then
                    all_done=0
                fi
            fi

            # Add the difference to cumulative total
            local size_diff=$((current_size - part_last_size[$i]))
            if [ "$size_diff" -gt 0 ]; then
                cumulative_downloaded=$((cumulative_downloaded + size_diff))
                part_last_size[$i]=$current_size
            fi

            current_total=$((current_total + current_size))
        done

        # Calculate throughput
        local bytes_diff=$((cumulative_downloaded - prev_downloaded))
        local throughput_mbps=0
        if [ "$bytes_diff" -gt 0 ]; then
            # Convert bytes/second to Mbps (megabits per second)
            # 1 byte = 8 bits, 1 MB = 1024*1024 bytes
            throughput_mbps=$((bytes_diff * 8 / 1024 / 1024))
        fi

        # Display progress on single line
        local total_mb=$((total_size / 1024 / 1024))
        local downloaded_mb=$((cumulative_downloaded / 1024 / 1024))
        local progress_bar=$(make_progress_bar "$cumulative_downloaded" "$total_size" 30)

        # Build status line with only active/failed parts
        local status_line=""
        if [ ${#active_parts[@]} -gt 0 ]; then
            for active_part in "${active_parts[@]}"; do
                status_line="${status_line}${active_part} "
            done
        fi

        # Clear line and update in place with throughput
        printf "\r\033[K%s %dMB/%dMB @ %dMbps | %s" "$progress_bar" "$downloaded_mb" "$total_mb" "$throughput_mbps" "$status_line"

        # Update for next iteration
        prev_downloaded=$cumulative_downloaded

        # Exit if all downloads are complete
        if [ "$any_active" -eq 0 ] && [ "$all_done" -eq 1 ]; then
            break
        fi

        sleep 1
    done

    printf "\n"
}

# Function to download with retry and resume
download_with_retry() {
    local url="$1"
    local output="$2"
    local expected_sha="$3"
    local retries=0

    while [ $retries -le $MAX_RETRIES ]; do
        if [ -f "$output" ]; then
            local current_size=$(stat -f%z "$output" 2>/dev/null || stat -c%s "$output" 2>/dev/null || echo 0)
            if [ "$current_size" -gt 0 ]; then
                # Resume download
                curl -k -L -C - -s -o "$output" "$url" || {
                    if [ $retries -eq $MAX_RETRIES ]; then
                        return 1
                    fi
                    retries=$((retries + 1))
                    sleep 2
                    continue
                }
            else
                # Fresh download
                curl -k -L -s -o "$output" "$url" || {
                    if [ $retries -eq $MAX_RETRIES ]; then
                        return 1
                    fi
                    retries=$((retries + 1))
                    sleep 2
                    continue
                }
            fi
        else
            # Fresh download
            curl -k -L -s -o "$output" "$url" || {
                if [ $retries -eq $MAX_RETRIES ]; then
                    return 1
                fi
                retries=$((retries + 1))
                sleep 2
                continue
            }
        fi

        # Verify SHA256
        local actual_sha=$(calculate_sha256 "$output")
        if [ "$actual_sha" = "$expected_sha" ]; then
            return 0
        else
            log_error "SHA256 mismatch for $(basename "$output")"
            log_error "Expected: $expected_sha"
            log_error "Got: $actual_sha"
            rm -f "$output"
            if [ $retries -eq $MAX_RETRIES ]; then
                return 1
            fi
            log_warning "Retrying download... ($((retries + 1))/$MAX_RETRIES)"
            retries=$((retries + 1))
            sleep 2
        fi
    done

    return 1
}

# Function to download and extract parts
download_and_extract_parts() {
    local temp_dir="$1"
    local target_dir="$2"
    shift 2
    local parts_array=("$@")

    local total_parts=${#parts_array[@]}

    log_info "Starting download and extraction to $target_dir"
    log_info "Downloading $total_parts parts with $MAX_CONCURRENT_DOWNLOADS concurrent connections"
    log_info "Streaming extraction - parts will be extracted as they download"
    echo ""

    local download_pids=()
    local failed=0

    # Create a named pipe for streaming
    local fifo="${temp_dir}/stream.fifo"
    mkfifo "$fifo"

    # Start tar extraction from the pipe in background
    # Check if pigz is available for faster decompression
    local extract_cmd
    if command -v pigz &> /dev/null; then
        extract_cmd="pigz -dc"
        log_info "Using pigz for faster decompression"
    else
        extract_cmd="gzip -dc"
    fi

    # Start extraction in background, reading from the fifo
    (
        $extract_cmd < "$fifo" | tar -x -C "$target_dir" || {
            touch "${temp_dir}/.extract_failed"
            exit 1
        }
    ) &
    local extract_pid=$!

    # Start progress monitor in background
    progress_monitor "$temp_dir" "${parts_array[@]}" &
    local monitor_pid=$!

    # Start concatenation loop that pipes to fifo
    (
        local parts_completed=0
        exec 3>"$fifo"  # Open fifo for writing

        while [ $parts_completed -lt $total_parts ]; do
            # Check if next part to append is ready
            part="${parts_array[$parts_completed]}"
            filename=$(basename $(echo "$part" | jq -r '.path'))
            part_file="${temp_dir}/${filename}"

            if [ -f "${part_file}.done" ]; then
                # Stream the part directly to the fifo
                cat "$part_file" >&3
                rm -f "${part_file}.done"

                if [ $KEEP_PARTS -eq 0 ]; then
                    rm -f "$part_file"
                fi

                parts_completed=$((parts_completed + 1))
            elif [ -f "${part_file}.failed" ]; then
                rm -f "${part_file}.failed"
                exec 3>&-  # Close the fifo
                exit 1
            else
                sleep 0.2
            fi
        done

        exec 3>&-  # Close the fifo when done
    ) &
    local concat_pid=$!

    # Start concurrent downloads
    for i in "${!parts_array[@]}"; do
        part="${parts_array[$i]}"
        path=$(echo "$part" | jq -r '.path')
        sha256=$(echo "$part" | jq -r '.sha256')
        filename=$(basename "$path")

        # Wait if we have max concurrent downloads
        while [ ${#download_pids[@]} -ge $MAX_CONCURRENT_DOWNLOADS ]; do
            for pid_idx in "${!download_pids[@]}"; do
                if ! kill -0 "${download_pids[$pid_idx]}" 2>/dev/null; then
                    unset download_pids[$pid_idx]
                fi
            done
            download_pids=("${download_pids[@]}")
            [ ${#download_pids[@]} -ge $MAX_CONCURRENT_DOWNLOADS ] && sleep 0.1
        done

        # Start download in background
        (
            local part_file="${temp_dir}/${filename}"
            if download_with_retry "${BASE_DOWNLOAD_URL}/${path}" "$part_file" "$sha256"; then
                touch "${part_file}.done"
            else
                touch "${part_file}.failed"
                exit 1
            fi
        ) &

        download_pids+=($!)
    done

    # Wait for concatenation to complete
    wait $concat_pid
    local concat_result=$?

    # Wait for extraction to complete
    wait $extract_pid
    local extract_result=$?

    # Stop progress monitor
    kill $monitor_pid 2>/dev/null
    wait $monitor_pid 2>/dev/null

    # Wait for any remaining background downloads to complete
    for pid in "${download_pids[@]}"; do
        if kill -0 "$pid" 2>/dev/null; then
            wait "$pid" 2>/dev/null || true
        fi
    done

    # Clean up the fifo
    rm -f "$fifo"

    # Check for failures
    if [ -f "${temp_dir}/.extract_failed" ]; then
        log_error "Extraction failed"
        return 1
    fi

    if [ $concat_result -ne 0 ]; then
        log_error "Failed to download all parts"
        return 1
    fi

    if [ $extract_result -ne 0 ]; then
        log_error "Extraction process failed"
        return 1
    fi

    log_success "Download and extraction completed"
    return 0
}

# Main execution
main() {
    log_info "Flux Bootstrap Client"
    log_info "Target directory: $TARGET_DIR"

    # Fetch bootstrap metadata
    log_info "Fetching bootstrap metadata from API"
    bootstrap_json=$(curl -k -s "$API_URL") || {
        log_error "Failed to fetch bootstrap metadata from $API_URL"
        EXIT_CODE=1
        exit 1
    }

    # Check if we got valid JSON
    if ! echo "$bootstrap_json" | jq . >/dev/null 2>&1; then
        log_error "Invalid JSON response from API"
        EXIT_CODE=1
        exit 1
    fi

    # Get the latest bootstrap (last key in the object)
    latest_key=$(echo "$bootstrap_json" | jq -r 'keys | last')

    if [ "$latest_key" = "null" ] || [ -z "$latest_key" ]; then
        log_error "No bootstrap data available"
        EXIT_CODE=1
        exit 1
    fi

    log_info "Using bootstrap: $latest_key"

    # Extract bootstrap information
    bootstrap_data=$(echo "$bootstrap_json" | jq -r ".\"$latest_key\"")
    block_height=$(echo "$bootstrap_data" | jq -r '.block_height')

    # Get parts information
    parts_json=$(echo "$bootstrap_data" | jq -c '.bootstrap_parts[]')

    # Convert to array
    parts=()
    while IFS= read -r part; do
        parts+=("$part")
    done <<< "$parts_json"

    log_info "Block height: $block_height"
    log_info "Number of parts: ${#parts[@]}"

    # Create temporary directory
    TEMP_DIR=$(mktemp -d) || {
        log_error "Failed to create temporary directory"
        EXIT_CODE=1
        exit 1
    }
    log_info "Using temporary directory: $TEMP_DIR"

    # Download and extract parts
    if ! download_and_extract_parts "$TEMP_DIR" "$TARGET_DIR" "${parts[@]}"; then
        log_error "Download and extraction failed"
        EXIT_CODE=1
        exit 1
    fi

    log_success "Bootstrap download and extraction completed successfully!"
    log_info "Files extracted to: $TARGET_DIR"
}

# Run main function
main

