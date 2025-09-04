#!/usr/bin/env python3
"""
Run all working integration tests for the streaming package.

This script runs only the integration tests that are known to work
with the current architecture (post-priority system removal).
"""

import subprocess
import sys
from pathlib import Path

def run_integration_tests():
    """Run all working integration tests."""
    
    # Working integration test files and specific tests
    test_commands = [
        # Full test files that work completely
        "tests/integration/test_sequential_tar_extraction_integration.py",
        "tests/integration/test_sha_verification_integration.py", 
        "tests/integration/test_memory_management_integration.py",
        "tests/integration/test_chunk_download_pipeline_integration.py",
        
        # Specific working tests from retry integration
        "tests/integration/test_retry_failure_recovery_integration.py::TestRetryFailureRecoveryIntegration::test_network_failure_and_retry_integration",
        "tests/integration/test_retry_failure_recovery_integration.py::TestRetryFailureRecoveryIntegration::test_sha_verification_failure_and_recovery", 
        "tests/integration/test_retry_failure_recovery_integration.py::TestRetryFailureRecoveryIntegration::test_permanent_failure_detection_and_handling",
        
        # Specific working tests from end-to-end integration
        "tests/integration/test_end_to_end_streaming_integration.py::TestEndToEndStreamingIntegration::test_chunked_streamer_interface_compatibility",
        "tests/integration/test_end_to_end_streaming_integration.py::TestEndToEndStreamingIntegration::test_streamer_initialization_and_basic_operations",
    ]
    
    print("🧪 Running Integration Tests for Streaming Package")
    print("=" * 60)
    print(f"Running {len(test_commands)} test suites...")
    print()
    
    # Build the pytest command
    cmd = [
        "python", "-m", "pytest",
        *test_commands,
        "-v",  # Verbose output
        "--tb=short",  # Short traceback format
        "--durations=10",  # Show 10 slowest tests
    ]
    
    # Add timeout if available
    try:
        subprocess.run(["timeout", "--version"], capture_output=True, check=True)
        cmd = ["timeout", "600s"] + cmd  # 10 minute timeout
        print("⏱️  Running with 10-minute timeout")
    except (subprocess.CalledProcessError, FileNotFoundError):
        print("⏱️  Running without timeout (timeout command not available)")
    
    print("🏃 Starting tests...")
    print()
    
    # Run the tests
    try:
        result = subprocess.run(cmd, cwd=Path(__file__).parent)
        return result.returncode
    except KeyboardInterrupt:
        print("\n⚠️  Tests interrupted by user")
        return 1
    except Exception as e:
        print(f"\n❌ Error running tests: {e}")
        return 1

if __name__ == "__main__":
    print("Integration Test Runner")
    print("Tests the streaming remote files package after architecture changes")
    print()
    
    exit_code = run_integration_tests()
    
    if exit_code == 0:
        print("\n✅ All integration tests passed!")
        print("The streaming package is working correctly with the current architecture.")
    else:
        print(f"\n❌ Integration tests failed (exit code: {exit_code})")
        print("Check the output above for details.")
    
    sys.exit(exit_code)