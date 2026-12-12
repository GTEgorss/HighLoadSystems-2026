BEGIN {
    FS = "\t"
}

NR > 1 && $1 != type {
    printf "%s\t%.0f\t%.0f\n", type, count, cents
    count = 0
    cents = 0
}

{
    type = $1
    count += $2
    cents += $3
}

END {
    if (NR > 0) {
        printf "%s\t%.0f\t%.0f\n", type, count, cents
    }
}
