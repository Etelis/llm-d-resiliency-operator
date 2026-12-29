rank=$1
action=${2:-pause}

children() { cat "/proc/$1/task/$1/children" 2>/dev/null || true; }

find_rank() {
  for dir in /proc/[0-9]*; do
    pid=${dir#/proc/}
    cmd=$(tr '\0' ' ' < "$dir/cmdline" 2>/dev/null || true)
    case "$cmd" in
      *"--data-parallel-rank $rank "*) echo "$pid"; return 0 ;;
    esac
  done
  return 1
}

api=$(find_rank) || { echo "no process serving rank $rank" >&2; exit 1; }
[ "$action" = probe ] && { echo "rank $rank api pid=$api"; exit 0; }

engine=
for child in $(children "$api"); do
  cmd=$(tr '\0' ' ' < "/proc/$child/cmdline" 2>/dev/null || true)
  case "$cmd" in
    *EngineCore*) engine=$child ;;
  esac
done
[ -n "$engine" ] || engine=$api

case "$action" in
  pause) echo "stopping rank $rank engine pid=$engine"; kill -STOP "$engine" ;;
  resume) echo "resuming rank $rank engine pid=$engine"; kill -CONT "$engine" ;;
  *) echo "unknown action $action" >&2; exit 1 ;;
esac
