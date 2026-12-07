#!/bin/bash

# 根据group.id修改server.properties中的idc/az配置（UAT环境使用）
# 本脚本由 startup.sh 在UAT环境启动时安装到 /opt/data/ 并执行
# 必须在应用启动前执行，否则应用已读取旧的idc/az配置

group_prop="/opt/settings/100004374/group.properties"
server_prop="/opt/settings/server.properties"
group_id=""

# 检查group.properties文件是否存在
if [ ! -f "$group_prop" ]; then
    echo "警告：文件 $group_prop 不存在，无法读取group.id"
    exit 1
fi

# 检查server.properties文件是否存在
if [ ! -f "$server_prop" ]; then
    echo "警告：文件 $server_prop 不存在，无法修改idc配置"
    exit 1
fi

# 读取group.id的值
group_id=$(grep "^group.id=" "$group_prop" | sed 's/^group.id=//' | tr -d '[:space:]')

# 检查是否成功获取group.id
if [ -z "$group_id" ]; then
    echo "警告：无法从 $group_prop 中获取group.id，不修改idc配置"
    exit 1
fi

echo "当前group.id的值为: $group_id"

# 根据group.id设置idc值（console appid 100004374 在UAT环境的分组id）
# group.id 在 81013951~81013959 区间（含边界，共9组）的属于 PTJQ 机房
# group.id 在 81013960~81013968 区间（含边界，共9组）的属于 PTOY 机房
# group.id 为 81014083、81014084 的属于 UAT-AWS 机房
# group.id 为 81014086、81014087、81014088 的属于 UAT 机房
# group.id 为 81014092、81014093 的属于 JOHOR 机房
if [ "$group_id" -ge 81013951 ] 2>/dev/null && [ "$group_id" -le 81013959 ] 2>/dev/null; then
    target_idc="PTJQ"
elif [ "$group_id" -ge 81013960 ] 2>/dev/null && [ "$group_id" -le 81013968 ] 2>/dev/null; then
    target_idc="PTOY"
elif [ "$group_id" = "81014083" ] || [ "$group_id" = "81014084" ]; then
    target_idc="UAT-AWS"
elif [ "$group_id" = "81014086" ] || [ "$group_id" = "81014087" ] || [ "$group_id" = "81014088" ]; then
    target_idc="UAT"
elif [ "$group_id" = "81014092" ] || [ "$group_id" = "81014093" ]; then
    target_idc="JOHOR"
else
    echo "group.id为 ${group_id}，不需要修改idc配置"
    exit 0
fi

# 修改idc配置
if grep -q "^idc=" "$server_prop"; then
    sed -i "s/^idc=.*/idc=$target_idc/" "$server_prop"
    echo "已将 $server_prop 中的idc修改为$target_idc"
else
    echo "idc=$target_idc" >> "$server_prop"
    echo "已在 $server_prop 中添加idc=$target_idc"
fi

# 修改az配置，值与idc保持一致
if grep -q "^az=" "$server_prop"; then
    sed -i "s/^az=.*/az=$target_idc/" "$server_prop"
    echo "已将 $server_prop 中的az修改为$target_idc"
else
    echo "az=$target_idc" >> "$server_prop"
    echo "已在 $server_prop 中添加az=$target_idc"
fi
