#!/bin/bash

# 根据group.name修改server.properties中的idc/az配置（UAT环境使用）
# 本脚本由 startup.sh 在UAT环境启动时安装到 /opt/data/ 并执行
# 必须在应用启动前执行，否则应用已读取旧的idc/az配置

group_prop="/opt/settings/100004374/group.properties"
server_prop="/opt/settings/server.properties"
group_name=""

# 检查group.properties文件是否存在
if [ ! -f "$group_prop" ]; then
    echo "警告：文件 $group_prop 不存在，无法读取group.name"
    exit 1
fi

# 检查server.properties文件是否存在
if [ ! -f "$server_prop" ]; then
    echo "警告：文件 $server_prop 不存在，无法修改idc配置"
    exit 1
fi

# 读取group.name的值，例如 group.name=xpipe-console-ptjq-captain-100004374
group_name=$(grep -m1 "^group\.name=" "$group_prop" | sed 's/^group\.name=//' | tr -d '[:space:]')

# 检查是否成功获取group.name
if [ -z "$group_name" ]; then
    echo "警告：无法从 $group_prop 中获取group.name，不修改idc配置"
    exit 1
fi

echo "当前group.name的值为: $group_name"

# 根据group.name里包含的关键字设置idc值，匹配不区分大小写，按顺序命中第一条即停止
# 包含 ptjq 的属于 PTJQ 机房
# 包含 ptoy 的属于 PTOY 机房
# 包含 uat-aws 的属于 UAT-AWS 机房
# 包含 sgp-nor 的属于 JOHOR 机房
# 包含 uat-captain、uat-1-captain、uat-2-captain 的属于 UAT 机房
group_name_lower=$(echo "$group_name" | tr 'A-Z' 'a-z')
case "$group_name_lower" in
    *ptjq*)
        target_idc="PTJQ"
        ;;
    *ptoy*)
        target_idc="PTOY"
        ;;
    *uat-aws*)
        target_idc="UAT-AWS"
        ;;
    *sgp-nor*)
        target_idc="JOHOR"
        ;;
    *uat-captain*|*uat-1-captain*|*uat-2-captain*)
        target_idc="UAT"
        ;;
    *)
        echo "group.name为 ${group_name}，不需要修改idc配置"
        exit 0
        ;;
esac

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
