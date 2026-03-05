#include <stdio.h>
#include <stdlib.h>
#include <errno.h>

#include "errExit.h"

void errExit(const char *msg) {
    if (errno != 0) {
        perror(msg);
    } else {
        fprintf(stderr, "%s\n", msg);
    }
    exit(EXIT_FAILURE);
}