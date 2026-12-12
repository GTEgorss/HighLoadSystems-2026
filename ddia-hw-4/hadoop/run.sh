set -eu

case "${1:-}" in
    plain|combined|degraded) mode=$1 ;;
    *) echo 'Usage: run.sh plain|combined|degraded' >&2
       exit 2 ;;
esac

output=/results/$mode
hdfs dfs -rm -r -f "$output"

set -- -mapper 'awk -f /lab/mapper.awk' -reducer 'awk -f /lab/aggregate.awk'
if [ "$mode" != plain ]
then
    set -- "$@" -combiner 'awk -f /lab/aggregate.awk'
fi

mapred streaming \
    -D mapreduce.framework.name=local \
    -D mapreduce.task.io.sort.mb=32 \
    -D mapreduce.job.reduces=1 \
    -input /events/events.csv -output "$output" "$@"

printf 'event_type\tcount\tamount_cents\n'
hdfs dfs -cat "$output/part-00000"
