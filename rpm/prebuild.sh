#!/bin/bash

set -exu  # Strict shell (w/o -o pipefail)

curl -LsSf https://tarantool.io/release/2/installer.sh | sudo bash
