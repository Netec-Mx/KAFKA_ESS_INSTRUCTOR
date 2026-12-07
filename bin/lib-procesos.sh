# Arranque y detención de consumidores y productores en segundo plano. Lo cargan los comun.sh
# de las prácticas, que definen RAIZ, fallar y kcg. La detención ordenada es SIGINT, igual que el
# Ctrl+C del alumno. Solo matar usa kill -9, para simular una caída.

PLAZO_CIERRE=30
PIDS=""

# en_fondo <comando...> desde la raíz del repo. Deja el PID en PID_APP. La salida se redirige al llamar.
# Un script deja a sus procesos de fondo ignorando SIGINT. En macOS y Linux set -m lo evita. En Git
# Bash no hace falta, y con set -m Windows los dejaría sin recibirlo.
en_fondo() {
  case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) ( cd "$RAIZ" && exec "$@" ) </dev/null & PID_APP=$! ;;
    *) set -m; ( cd "$RAIZ" && exec "$@" ) </dev/null & PID_APP=$!; set +m ;;
  esac
  PIDS="$PIDS $PID_APP"
}

# Un SIGINT que llega antes de que el proceso esté listo puede perderse. Cada proceso lanzado se
# registra con una de estas dos, que dicen cómo se sabe que está listo.
# imprime_en <archivo>. El archivo con su salida ya tiene una línea.
imprime_en() { eval "SALIDA_${PID_APP}=\$1"; }
# une_a <grupo> <client.id>. Ya es miembro activo del grupo. Para kafka-console-consumer.sh, que no
# imprime nada al arrancar. El client.id es único por proceso.
une_a() { eval "GRUPO_${PID_APP}=\$1; CLIENTE_${PID_APP}=\$2"; }

es_miembro() {
  kcg --describe --group "$1" --members 2>/dev/null </dev/null | tr -d '\r' | awk -v g="$1" -v c="$2" '$1==g && $4==c {f=1} END {exit !f}'
}

# Espera a que el proceso $1 esté listo. Falso si a los PLAZO_CIERRE segundos no lo está, con el
# motivo en MOTIVO. Si el proceso ya terminó no hay nada que esperar.
esperar_arranque() {
  eval "arranque=\${SALIDA_$1:-}; grupo_arranque=\${GRUPO_$1:-}; cliente_arranque=\${CLIENTE_$1:-}"
  limite_arranque=$(( $(date +%s) + PLAZO_CIERRE ))
  if [ -n "$arranque" ]; then
    MOTIVO="no imprimió su primera línea en ${PLAZO_CIERRE} s"
    until grep -q . "$arranque" 2>/dev/null; do
      kill -0 "$1" 2>/dev/null || return 0
      [ "$(date +%s)" -gt "$limite_arranque" ] && return 1
      sleep 0.2
    done
  elif [ -n "$grupo_arranque" ]; then
    MOTIVO="no apareció en el grupo ${grupo_arranque} en ${PLAZO_CIERRE} s"
    while kill -0 "$1" 2>/dev/null; do
      es_miembro "$grupo_arranque" "$cliente_arranque" && return 0
      [ "$(date +%s)" -gt "$limite_arranque" ] && return 1
      sleep 0.2
    done
  fi
  return 0
}

# Un PID ya detenido sale de la lista, para no enviar señales a otro proceso que lo reutilice.
olvidar() { PIDS="$(echo " $PIDS " | sed "s/ $1 / /")"; }

# Verdadero si el proceso $1 terminó antes del segundo $2 del reloj.
esperar_fin() {
  while kill -0 "$1" 2>/dev/null; do
    [ "$(date +%s)" -gt "$2" ] && return 1
    sleep 0.2
  done
}

# Cierre ordenado. Deja el código de salida en CODIGO. Si el proceso no cierra, el script termina
# con error y el proceso sigue abierto.
detener() {
  esperar_arranque "$1" || fallar "El proceso $1 ${MOTIVO}."
  kill -INT "$1" 2>/dev/null
  esperar_fin "$1" $(( $(date +%s) + PLAZO_CIERRE )) || fallar "El proceso $1 no cerró con SIGINT en ${PLAZO_CIERRE} s."
  wait "$1" 2>/dev/null
  CODIGO=$?
  olvidar "$1"
}

# Caída. No deja cerrar nada en orden.
matar() { kill -9 "$1" 2>/dev/null; wait "$1" 2>/dev/null; olvidar "$1"; }

# Para el trap EXIT. Cierra en orden lo que quedó abierto y avisa de lo que no cierre.
detener_todo() {
  for p in $PIDS; do
    if esperar_arranque "$p"; then
      kill -INT "$p" 2>/dev/null
    else
      echo "[ERROR] El proceso $p ${MOTIVO} y no recibe SIGINT." >&2
    fi
  done
  limite_cierre=$(( $(date +%s) + PLAZO_CIERRE ))
  for p in $PIDS; do
    esperar_fin "$p" "$limite_cierre" || echo "[ERROR] El proceso $p sigue abierto, no cerró con SIGINT en ${PLAZO_CIERRE} s." >&2
  done
}
