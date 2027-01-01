#!/usr/bin/env bash

# Usage: ./run_command.sh "log path" "status path" command

echo "${@:3}"
echo "logging to $1, and status to $2"

# Strip ANSI color codes to make the log file readable.
# - trap '' INT: ignore interrupts in sed
# -      sed -u: unbuffered output
strip_ansi() {
  (trap '' INT; sed -u -e 's/\x1b\[[0-9;]*m//g')
}

# Run the command and log the output to both the terminal and the log file.
# - CLICOLOR_FORCE=1: force color output, see https://bixense.com/clicolors/
# -           tee -i: ignore interrupts in tee
CLICOLOR_FORCE=1 "${@:3}" 2>&1 | tee -i >(strip_ansi > "$1")

# Retrieve the return status.
RET_STATUS="${PIPESTATUS[0]}"

# Publish only when RiseDev still owns the parent directory. Readiness
# checks use file existence as the early-exit signal, so publish it atomically.
if status_tmp=$(mktemp -- "$2.XXXXXX" 2>/dev/null); then
    if ! printf 'status %s\n' "$RET_STATUS" > "$status_tmp" ||
        ! mv -f -- "$status_tmp" "$2" 2>/dev/null; then
        rm -f -- "$status_tmp"
    fi
fi

# Show the return status in both outputs.
echo "$(date -u) [risedev]: Program exited with ${RET_STATUS}" >> "$1"
echo "Program exited with ${RET_STATUS}, press Ctrl+C again to close the window."

while true; do
    read -r
done
