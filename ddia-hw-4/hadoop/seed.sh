set -euo pipefail

if hdfs dfs -test -e /events/events.csv
then
    exit 0
fi

until hdfs dfsadmin -report -live | grep '^Live datanodes (3):' >/dev/null
do
    sleep 2
done

hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /events
hdfs dfs -rm -f /events/events.tmp
awk -f /lab/generate.awk | hdfs dfs -put - /events/events.tmp
hdfs dfs -mv /events/events.tmp /events/events.csv
hdfs dfs -ls /events/events.csv
