#!/bin/bash
# usage: bash run_dedup.sh <attempt.py> <run_name>      (LIMIT=30 bash ... for a short test)
source "$(dirname "$(readlink -f "$0")")/paths.sh"
ATT=$(readlink -f "$1")
R=${RUN_DIR:-$H/mrp/runs/$2}
LIMIT=${LIMIT:-900}
GRACE=60
rm -rf $R && mkdir -p $R/tbl $R/events $R/box $R/unit $R/unit_events
cp "$ATT" $R/attempt.py
cp -r $IVY $R/ivy
cp /etc/passwd $R/passwd && getent passwd $(id -u) >> $R/passwd
cp /etc/group $R/group && getent group $(id -g) >> $R/group
date +%s.%N > $R/outside_start
timeout --kill-after=10 $((LIMIT + GRACE)) bwrap \
  --die-with-parent \
  --unshare-net \
--clearenv \
  --ro-bind /usr /usr \
  --ro-bind-try /lib /lib \
  --ro-bind-try /lib64 /lib64 \
  --ro-bind-try /bin /bin \
  --ro-bind-try /sbin /sbin \
  --ro-bind /etc /etc \
  --ro-bind $R/passwd /etc/passwd \
  --ro-bind $R/group /etc/group \
  --proc /proc \
  --dev /dev \
  --tmpfs /tmp \
  --ro-bind $ENV $ENV --ro-bind-try $PYBASE $PYBASE --ro-bind-try $JHOME $JHOME \
  --bind $R/ivy $H/.ivy2 \
  --ro-bind $H/mrp/out/data $H/mrp/out/data \
  --ro-bind $H/mrp/box_dedup.py $H/mrp/box_dedup.py \
  --ro-bind $H/mrp/box_merge.py $H/mrp/box_merge.py \
  --ro-bind $R/attempt.py $R/attempt.py \
  --bind $R/tbl $R/tbl \
  --bind $R/events $R/events \
  --bind $R/box $R/box \
  --setenv HOME $H \
  --setenv JAVA_HOME $JHOME \
  --setenv JAVA_TOOL_OPTIONS -Duser.home=$H \
  --setenv PATH $ENV/bin:$JHOME/bin:/usr/bin:/bin \
  --chdir /tmp \
  $ENV/bin/python $H/mrp/box_merge.py --attempt $R/attempt.py --data $H/mrp/out/data --table $R/tbl/table --events $R/events --box-result $R/box/box.json --time-limit $LIMIT > $R/box_stdout.txt 2>&1
echo $? > $R/box_exit
date +%s.%N > $R/outside_end
if [ "${SKIP_CHECKS:-0}" = "1" ]; then rm -rf $R/ivy; echo "skipped: unit tests and gate (timing-only repeat)" > $R/checks_skipped; exit 0; fi
timeout --kill-after=10 300 bwrap \
  --die-with-parent \
  --unshare-net \
--clearenv \
  --ro-bind /usr /usr \
  --ro-bind-try /lib /lib \
  --ro-bind-try /lib64 /lib64 \
  --ro-bind-try /bin /bin \
  --ro-bind-try /sbin /sbin \
  --ro-bind /etc /etc \
  --ro-bind $R/passwd /etc/passwd \
  --ro-bind $R/group /etc/group \
  --proc /proc \
  --dev /dev \
  --tmpfs /tmp \
  --ro-bind $ENV $ENV --ro-bind-try $PYBASE $PYBASE --ro-bind-try $JHOME $JHOME \
  --bind $R/ivy $H/.ivy2 \
  --ro-bind $H/mrp/out/data $H/mrp/out/data \
  --ro-bind $H/mrp/box_dedup.py $H/mrp/box_dedup.py \
  --ro-bind $H/mrp/box_unit.py $H/mrp/box_unit.py \
  --ro-bind $H/mrp/unit_cases.py $H/mrp/unit_cases.py \
  --ro-bind $R/attempt.py $R/attempt.py \
  --bind $R/unit $R/unit \
  --bind $R/unit_events $R/unit_events \
  --setenv HOME $H \
  --setenv JAVA_HOME $JHOME \
  --setenv JAVA_TOOL_OPTIONS -Duser.home=$H \
  --setenv PATH $ENV/bin:$JHOME/bin:/usr/bin:/bin \
  --chdir /tmp \
  $ENV/bin/python $H/mrp/box_unit.py --task merge --attempt $R/attempt.py --data $H/mrp/out/data --work $R/unit --events $R/unit_events > $R/unit_stdout.txt 2>&1
echo $? > $R/unit_exit
rm -rf $R/ivy
cd $H/mrp && JAVA_HOME=$JHOME PATH=$JHOME/bin:$ENV/bin:$PATH $ENV/bin/python ${GATE:-gate_merge.py} --run $R