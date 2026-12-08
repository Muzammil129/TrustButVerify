#!/bin/bash
# run_smoke.sh - trial run of one attempt on the first 2 batches only (smoke loop, 17 Nov).
# Same box and rules as run_merge.sh / run_dedup.sh (first bwrap block only):
# no unit tests, no gate, no answer key. The caller reads $R/box/box.json for crash / no crash.
# usage: RUN_DIR=<dir> LIMIT=<s> bash run_smoke.sh <merge|dedup> <attempt.py>
source "$(dirname "$(readlink -f "$0")")/paths.sh"
TASK=$1
ATT=$(readlink -f "$2")
R=$RUN_DIR
LIMIT=${LIMIT:-180}
GRACE=30
DATA=$H/mrp/out/smoke_data
rm -rf $R && mkdir -p $R/tbl $R/out $R/events $R/box
cp "$ATT" $R/attempt.py
cp -r $IVY $R/ivy
cp /etc/passwd $R/passwd && getent passwd $(id -u) >> $R/passwd
cp /etc/group $R/group && getent group $(id -g) >> $R/group
if [ "$TASK" = "merge" ]; then
  CMD="$H/mrp/box_merge.py --attempt $R/attempt.py --data $DATA --table $R/tbl/table"
else
  CMD="$H/mrp/box_dedup.py --attempt $R/attempt.py --data $DATA --out $R/out/table"
fi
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
  --ro-bind $DATA $DATA \
  --ro-bind $H/mrp/box_dedup.py $H/mrp/box_dedup.py \
  --ro-bind $H/mrp/box_merge.py $H/mrp/box_merge.py \
  --ro-bind $R/attempt.py $R/attempt.py \
  --bind $R/tbl $R/tbl \
  --bind $R/out $R/out \
  --bind $R/events $R/events \
  --bind $R/box $R/box \
  --setenv HOME $H \
  --setenv JAVA_HOME $JHOME \
  --setenv JAVA_TOOL_OPTIONS -Duser.home=$H \
  --setenv PATH $ENV/bin:$JHOME/bin:/usr/bin:/bin \
  --chdir /tmp \
  $ENV/bin/python $CMD --events $R/events --box-result $R/box/box.json --time-limit $LIMIT > $R/box_stdout.txt 2>&1
echo $? > $R/box_exit
rm -rf $R/ivy