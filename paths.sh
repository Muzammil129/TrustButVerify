# paths.sh: every path the harness needs, in one place.
# Defaults to $HOME. Set MRP_* environment variables to override.
H=${MRP_HOME:-$HOME}              # folder that contains mrp/
ENV=${MRP_ENV:-$H/envs/mrp}                                          # python env (pyspark + delta)
JHOME=${MRP_JAVA:-$ENV/lib/jvm}                                      # Java 11
IVY=${MRP_IVY:-$H/.ivy2}                                             # Delta jar cache
PYBASE=$(dirname "$(dirname "$(readlink -f "$ENV/bin/python")")")   # where python really lives (uv envs point outside ENV)