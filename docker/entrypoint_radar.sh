#!/bin/bash
set -e
case "$SCRIPT_TYPE" in
  audit) exec python /app/audit_coverage.py ;;
  *)     exec python /app/process_s1_gee.py ;;
esac
