"""E2E runner: one shared server for the main suites + dedicated auth server.

Usage: .venv/bin/python tests/run_e2e.py
"""

from __future__ import annotations

import sys

import harness
from harness import Server

# Importing registers the @test functions
import e2e_query  # noqa: F401
import e2e_control  # noqa: F401
import e2e_worker  # noqa: F401
import e2e_worker_ack_batch  # noqa: F401
import e2e_worker_pull_filter  # noqa: F401
import e2e_worker_pull_tags  # noqa: F401
import e2e_job_weight  # noqa: F401
import e2e_job_stream  # noqa: F401
import e2e_flow  # noqa: F401
import e2e_admin  # noqa: F401
import e2e_simple  # noqa: F401
import e2e_simple_extras  # noqa: F401
import e2e_audit_fixes  # noqa: F401
import e2e_audit_v2  # noqa: F401
import e2e_spec_align  # noqa: F401
import e2e_realistic  # noqa: F401
import e2e_edge  # noqa: F401
import e2e_telemetry  # noqa: F401
import e2e_serialization  # noqa: F401
import e2e_hardening  # noqa: F401
import e2e_durations  # noqa: F401
import e2e_durations_simple  # noqa: F401
import e2e_sdk_clamps  # noqa: F401
import e2e_compat  # noqa: F401
import e2e_connection_close  # noqa: F401
import test_audit_auth_barrier
import test_audit_queue_flow
import test_audit_rate_gate_close
import test_audit_simple
import test_audit_simple_close
import test_audit_transport
import test_audit_worker
import test_audit_worker_batch
import test_compat_options
import test_compat_simple
import test_prod_v2_conn_lifecycle
import test_prod_v2_simple
import test_prod_v2_simple_close
import test_prod_v2_tls_framing
import test_prod_v2_worker_close
import test_prod_v2_worker_proto
import test_skeptic_r1_conn
import test_skeptic_r1_shutdown
import test_skeptic_r1_socket_io
import test_skeptic_r1_worker
import test_hotpath_parity
import test_worker_ack_frontier_and_hotpaths
import test_worker_pause_and_idle_flusher
import test_worker_name_processed_by
import test_worker_pull_errors
import test_worker_pull_filter
import test_worker_pull_tags
import test_worker_wire_errors
import test_job_weight
import test_job_stream
import test_job_stream_sub
from e2e_auth import run_auth_tests
from e2e_worker_refusals import CHECKS as REFUSAL_CHECKS, run_refusal_tests
from worker_fakes import run_module


def main() -> int:
    print(
        f"collected {len(harness.TESTS)} shared-server tests + 3 auth tests"
        f" + {len(REFUSAL_CHECKS)} worker-refusal tests + broker-free worker/compat tests\n"
    )
    server = Server().start()
    try:
        failed = harness.run_registered(server)
    finally:
        server.stop()

    failed += run_auth_tests()
    failed += e2e_audit_fixes.run_standalone_audit_tests()
    failed += run_refusal_tests()
    total = len(harness.TESTS) + 3 + 3 + len(REFUSAL_CHECKS)  # +3 standalone audit checks
    # Broker-free Worker error-path and 0.2.0-compatibility tests (also
    # collected by pytest).
    for module in (
        test_worker_name_processed_by,
        test_worker_pull_errors,
        test_worker_pull_filter,
        test_worker_pull_tags,
        test_worker_wire_errors,
        test_job_weight,
        test_job_stream,
        test_job_stream_sub,
        test_compat_options,
        test_compat_simple,
        test_audit_transport,
        test_audit_auth_barrier,
        test_audit_queue_flow,
        test_audit_worker,
        test_audit_worker_batch,
        test_audit_simple,
        test_audit_simple_close,
        test_audit_rate_gate_close,
        test_prod_v2_tls_framing,
        test_prod_v2_conn_lifecycle,
        test_prod_v2_worker_close,
        test_prod_v2_worker_proto,
        test_prod_v2_simple,
        test_prod_v2_simple_close,
        test_skeptic_r1_conn,
        test_skeptic_r1_socket_io,
        test_skeptic_r1_worker,
        test_skeptic_r1_shutdown,
        test_hotpath_parity,
        test_worker_ack_frontier_and_hotpaths,
        test_worker_pause_and_idle_flusher,
    ):
        count, module_failed = run_module(module)
        total += count
        failed += module_failed
    print(f"\n{total - failed}/{total} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
