# Закреплённый Go-движок для сверок; подключается через `.`. Сдвиг коммита — отдельная работа с переносом изменений generator/engine.
EDGE_COMMIT=d90ea21c7ddfe02b534602b71b9d9cb86ff853fa
# edge_unpack ПАПКА — раскладывает capacitylab-edge на закреплённом коммите. CAPACITYLAB_EDGE — его git-репозиторий
# (только читается) или файл `git archive --format=tar` этого коммита.
edge_unpack() {
  local into=$1 have
  [ -n "${CAPACITYLAB_EDGE:-}" ] || { echo "нужна переменная CAPACITYLAB_EDGE: репозиторий capacitylab-edge или его git archive" >&2; return 1; }
  [ "$(cat "$into/.commit" 2>/dev/null)" = "$EDGE_COMMIT" ] && return 0
  if [ -f "$CAPACITYLAB_EDGE" ]; then
    have=$(git get-tar-commit-id < "$CAPACITYLAB_EDGE" 2>/dev/null)
    case $have in "$EDGE_COMMIT"*) ;; *) echo "в $CAPACITYLAB_EDGE коммит ${have:-неизвестен}, а нужен $EDGE_COMMIT" >&2; return 1 ;; esac
    rm -rf "$into"; mkdir -p "$into"; tar -xf "$CAPACITYLAB_EDGE" -C "$into" || return 1
  else
    git -C "$CAPACITYLAB_EDGE" cat-file -e "$EDGE_COMMIT^{commit}" 2>/dev/null || { echo "в $CAPACITYLAB_EDGE нет коммита $EDGE_COMMIT: выполните git fetch" >&2; return 1; }
    rm -rf "$into"; mkdir -p "$into"; git -C "$CAPACITYLAB_EDGE" archive "$EDGE_COMMIT" | tar -x -C "$into" || return 1
  fi
  echo "$EDGE_COMMIT" > "$into/.commit"
}
