BEGIN {
    split("view click add_to_cart purchase refund", types, " ")
    target = 220 * 1024 * 1024

    for (i = 1; bytes < target; i++) {
        type = types[(i - 1) % 5 + 1]
        cents = (type == "view" || type == "click") ? 0 : (i * 73) % 200000
        line = sprintf("%d,%d,%s,%d,%d.%02d",
            i, (i - 1) % 100000 + 1, type, 1790812800 + i % 86400,
            int(cents / 100), cents % 100)
        if (i % 100000 == 0) {
            line = "broken,row"
        }
        print line
        bytes += length(line) + 1
    }
}
