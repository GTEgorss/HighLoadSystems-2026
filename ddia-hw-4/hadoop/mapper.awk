BEGIN {
    FS = ","
}

NF != 5 || $1 !~ /^[1-9][0-9]*$/ || $2 !~ /^[1-9][0-9]*$/ ||
    $3 !~ /^(view|click|add_to_cart|purchase|refund)$/ ||
    $4 !~ /^[0-9]+$/ || $5 !~ /^-?[0-9]+[.][0-9][0-9]$/ {
    print "reporter:counter:Events,Bad rows,1" > "/dev/stderr"
    next
}

{
    cents = $5
    sub(/[.]/, "", cents)
    printf "%s\t1\t%.0f\n", $3, cents + 0
}
