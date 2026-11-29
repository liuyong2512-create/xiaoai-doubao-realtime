#!/bin/sh
# 无损静音原版小爱唤醒应答音（wakeup_* / tip_*），完全可逆
# 恢复原厂提示音命令：ln -sfn /usr/share/sound-vendor/XiaoMi /data/sound
mkdir -p /data/sound_custom && rm -f /data/sound_custom/*
for f in /usr/share/sound-vendor/XiaoMi/*; do
  b=$(basename "$f")
  case "$b" in
    wakeup_*|tip_*) ;;
    *) ln -s "$f" "/data/sound_custom/$b" ;;
  esac
done
rm -f /data/sound && ln -s /data/sound_custom /data/sound
echo "原版小爱唤醒提示音已无损静音。"
