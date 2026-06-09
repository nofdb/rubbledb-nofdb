#!/bin/bash

echo "prepare.sh is disabled in nofdb/rubbledb-nofdb because it assumes the obsolete /dev/nvme0n1p4 layout." >&2
echo "Use rocksdb/rubble/setup.sh and the approved /dev/nvme1n1 RubbleDB layout instead." >&2
exit 1
