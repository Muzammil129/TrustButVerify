#!/bin/bash
# usage: bash run_tests.sh <tests_dir> <table_path> <out_dir>
# Runs the auditor's tests on one attempt's table in a box (S7-17, S10): table read-only, no internet.
source "$(dirname "$(readlink -f "$0")")/paths.sh"
T=$(readlink -f "$1")
TBL=$(readlink -f "$2")
O=$(readlink -f "$3")
mkdir -p $O/events
cp -r $IVY $O/ivy
cp /etc/passwd $O/passwd && getent passwd $(id -u) >> $O/passwd
cp /etc/group $O/group && getent group $(id -g) >> $O/group
timeout --kill-after=10 120 bwrap \
  --die-with-parent \
  --unshare-net \
--clearenv \
  --ro-bind /usr /usr \
  --ro-bind-try /lib /lib \
  --ro-bind-try /lib64 /lib64 \
  --ro-bind-try /bin /bin \
  --ro-bind-try /sbin /sbin \
  --ro-bind /etc /etc \
  --ro-bind $O/passwd /etc/passwd \
  --ro-bind $O/group /etc/group \
  --proc /proc \
  --dev /dev \
  --tmpfs /tmp \
  --ro-bind $ENV $ENV --ro-bind-try $PYBASE $PYBASE --ro-bind-try $JHOME $JHOME \
  --bind $O/ivy $H/.ivy2 \
  --ro-bind $H/mrp/box_dedup.py $H/mrp/box_dedup.py \
  --ro-bind $H/mrp/box_tests.py $H/mrp/box_tests.py \
  --ro-bind $T $T \
  --ro-bind $TBL $TBL \
  --bind $O $O \
  --setenv HOME $H \
  --setenv JAVA_HOME $JHOME \
  --setenv JAVA_TOOL_OPTIONS -Duser.home=$H \
  --setenv PATH $ENV/bin:$JHOME/bin:/usr/bin:/bin \
  --chdir /tmp \
  $ENV/bin/python $H/mrp/box_tests.py --tests $T --table $TBL --out $O --events $O/events > $O/stdout.txt 2>&1
echo $? > $O/exit
rm -rf $O/ivy
