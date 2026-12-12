set -eu

redis-benchmark -q -n 10000 -c 20 -r 10000 ZADD leaderboard __rand_int__ player:__rand_int__
redis-benchmark -q -n 10000 -c 20 ZREVRANGE leaderboard 0 9
printf '\nPlayers\n'
redis-cli ZCARD leaderboard
printf '\nTop 10 (player, score)\n'
redis-cli ZREVRANGE leaderboard 0 9 WITHSCORES
printf '\nPersistence\n'
redis-cli INFO persistence | grep -E '^aof_(enabled|last_write_status):'
