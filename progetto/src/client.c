#include <stdlib.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <errno.h>

#include "richiestaRispostaErrori.h"
#include "errExit.h"

#define FIFO_SERVER_PATH "/tmp/fifo_server_"       
#define FIFO_CLIENT_BASE "/tmp/fifo_client_"       
#define MAX_FIFO_PATH 64                           

/* ========================== PROTOTIPI FUNZIONI ========================== */
static void terminaClient(int sig);
static void cleanup(void);

static char percorsoFifoClient[MAX_FIFO_PATH];

int main(int argc, char *argv[])
{
    if (argc != 2) {
        fprintf(stderr, "Utilizzo: %s <percorso_file>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    if (strlen(argv[1]) >= MAX_LEN_PATH)
        errExit("Errore: percorso troppo lungo (massimo 511 caratteri)");

    snprintf(percorsoFifoClient, sizeof(percorsoFifoClient),
             "%s%d", FIFO_CLIENT_BASE, getpid());

    if (signal(SIGINT, terminaClient) == SIG_ERR)
        errExit("signal");
    if (atexit(cleanup) != 0)
        errExit("atexit");

    printf("<Client> Creazione FIFO %s...\n", percorsoFifoClient);
    if (mkfifo(percorsoFifoClient, S_IRUSR | S_IWUSR | S_IWGRP) == -1) {
        if (errno != EEXIST)   
            errExit("mkfifo client");
    }
    printf("<Client> FIFO %s creata!\n", percorsoFifoClient);

    printf("<Client> Apertura FIFO server %s...\n", FIFO_SERVER_PATH);
    int fdServer = open(FIFO_SERVER_PATH, O_WRONLY);
    if (fdServer == -1)
        errExit("open FIFO server");

    struct Richiesta richiesta = {0};
    richiesta.pidClient = getpid();
    strncpy(richiesta.pathnameFile, argv[1], sizeof(richiesta.pathnameFile) - 1);

    printf("<Client> Invio richiesta per file: %s\n", richiesta.pathnameFile);
    ssize_t nwrite = write(fdServer, &richiesta, sizeof(richiesta));
    if (nwrite != sizeof(richiesta))
        errExit("write FIFO server");

    printf("<Client> Apertura FIFO client %s...\n", percorsoFifoClient);
    int fdClient = open(percorsoFifoClient, O_RDONLY);
    if (fdClient == -1)
        errExit("open FIFO client");

    struct Risposta risposta;
    ssize_t nread = read(fdClient, &risposta, sizeof(risposta));
    if (nread != sizeof(risposta))
        errExit("read FIFO client");

    if (risposta.codiceRisposta != 0 && risposta.codiceRisposta != CLOSE_FILE_E)
        errExit(getErrorMessage(risposta.codiceRisposta));

    printf("<Client> Lo SHA256 è:\n  %s\n", risposta.hashFile);

    if (risposta.codiceRisposta == CLOSE_FILE_E)
        fprintf(stderr, "%s", getErrorMessage(risposta.codiceRisposta));

    if (close(fdClient) == -1)
        errExit("close FIFO client");

    return 0;
}

/* ========= FUNZIONI ========== */

// cleanup chiamato da atexit
static void cleanup(void) {
    if (percorsoFifoClient[0] != '\0') {
        if (unlink(percorsoFifoClient) == 0)
            printf("<Client> FIFO %s rimossa dal filesystem\n", percorsoFifoClient);
    }
}

static void terminaClient(int sig) {
    (void)sig;  
    cleanup();
    _exit(EXIT_SUCCESS);
}
