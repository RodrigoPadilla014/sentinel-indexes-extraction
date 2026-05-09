#!/bin/bash
set -e
case "$SCRIPT_TYPE" in
  vi)    exec python /app/process_vi.py ;;
  ndvi)  exec python /app/process_shapefile.py ;;
  audit) exec python /app/audit_vegetation_coverage.py ;;
  *)     echo "ERROR: Unknown SCRIPT_TYPE='$SCRIPT_TYPE'. Expected: vi, ndvi, audit." >&2; exit 1 ;;
esac
