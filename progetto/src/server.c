#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <signal.h>
#include <string.h>
#include <stdlib.h>
#include <openssl/sha.h>
#include <pthread.h>
#include <errno.h>

#include "errExit.h"
#include "richiestaRispostaErrori.h"

#define DIMENSIONE_CACHE 1024
#define MASSIMO_THREAD 64
#define DIMENSIONE_BUFFER 32
#define DIMENSIONE_HASH_STRINGA 65

// Configurazione del server
typedef struct {
    char *percorsoFifoServer;
    char *basePercorsoFifoClient;
    int descrittoreFifoServer;
    int descrittoreFifoServerExtra;
    long dimensionePoolThread;
    volatile sig_atomic_t serverInEsecuzione;
} ConfigurazioneServer;

// Nodo per lista client in attesa dello stesso hash file
typedef struct NodoCliente {
    pid_t pidCliente;
    struct NodoCliente *next;
} NodoCliente;

// Nodo per liste richieste (pendenti e in elaborazione)
typedef struct NodoListaRichieste {
    short codiceErrore;
    char percorsoFile[MAX_LEN_PATH];
    time_t tempoUltimaModifica;
    size_t dimensioneFile;
    NodoCliente *clienti;
    struct NodoListaRichieste *next;
} NodoListaRichieste;

// Nodo per tabella cache
typedef struct NodoVoceCache {
    char percorsoFile[MAX_LEN_PATH];
    time_t tempoUltimaModifica;
    uint8_t hashSha256[SHA256_DIGEST_LENGTH];
    struct NodoVoceCache *next;
} NodoVoceCache;

// Struttura per gestione stato del server
typedef struct {
    NodoListaRichieste *testaRichiestePendenti;
    NodoListaRichieste *testaRichiesteInElaborazione;
    NodoVoceCache *cache[DIMENSIONE_CACHE];
    pthread_t threadLavoratori[MASSIMO_THREAD];
    
    pthread_mutex_t mutexListe;
    pthread_cond_t condizioneListe;
    pthread_mutex_t mutexCache;
} StatoServer;

// Variabili globali
ConfigurazioneServer config = {
    .percorsoFifoServer = "/tmp/fifo_server_",
    .basePercorsoFifoClient = "/tmp/fifo_client_",
    .descrittoreFifoServer = -1,
    .descrittoreFifoServerExtra = -1,
    .serverInEsecuzione = 1
};

StatoServer server;

/* ========================== PROTOTIPI FUNZIONI ========================== */

// Gestione richieste
void gestisciNuovaRichiesta(struct Richiesta *richiesta);
NodoListaRichieste* creaNodoRichiesta(struct Richiesta *richiesta, struct stat *infoFile);
void aggiungiClienteARichiesta(NodoListaRichieste *richiesta, pid_t pidClient);
void inserisciRichiestaOrdinata(NodoListaRichieste *nuovaRichiesta);

// Thread lavoratore
void* threadLavoratore(void *arg);
void elaboraRichiesta(NodoListaRichieste *richiesta);

// Gestione risposte
void inviaRisposta(NodoListaRichieste *richiesta, struct Risposta *risposta);
void inviaRispostaACliente(struct Risposta *risposta, pid_t pidClient);

// Gestione cache
unsigned int calcolaHashCache(const char *percorso, time_t tempoModifica);
NodoVoceCache* cercaInCache(const char *percorsoFile, time_t tempoModifica);
void inserisciInCache(const char *percorsoFile, time_t tempoModifica, const uint8_t *hashSha256);
void puliziaCache(void);

// Utilities
short calcolaHashFile(const char *nomeFile, uint8_t *hash);
void liberaListaClienti(NodoCliente *clienti);
void gestisciErrore(const char *messaggio, int codiceErrore);

// Gestione server
void inizializzaServer(void);
void avviaPoolThread(void);
void gestisciRichiesteClient(void);
void quitServer(void);

/* ========================== FUNZIONI ========================== */

void inizializzaServer(void) {
    server.testaRichiestePendenti = NULL;
    server.testaRichiesteInElaborazione = NULL;
    
    for (int i = 0; i < DIMENSIONE_CACHE; i++) {
        server.cache[i] = NULL;
    }
    
    pthread_mutex_init(&server.mutexListe, NULL);
    pthread_cond_init(&server.condizioneListe, NULL);
    pthread_mutex_init(&server.mutexCache, NULL);
}

void gestisciNuovaRichiesta(struct Richiesta *richiesta) {
    struct stat infoFile;
    time_t tempoModifica = 0;
    short codiceErrore = 0;

    if (stat(richiesta->pathnameFile, &infoFile) != 0) {
        codiceErrore = STAT_FILE_E;
    } else {
        tempoModifica = infoFile.st_mtime;
    }

    pthread_mutex_lock(&server.mutexListe);

    // Cerca nella lista di richieste in elaborazione
    NodoListaRichieste *nodo = server.testaRichiesteInElaborazione;
    while (nodo != NULL) {
        if (strcmp(nodo->percorsoFile, richiesta->pathnameFile) == 0 &&
            nodo->tempoUltimaModifica == tempoModifica) {
            aggiungiClienteARichiesta(nodo, richiesta->pidClient);
            pthread_mutex_unlock(&server.mutexListe);
            return;
        }
        nodo = nodo->next;
    }

    // Cerca nella lista di richieste pendenti
    nodo = server.testaRichiestePendenti;
    while (nodo != NULL) {
        if (strcmp(nodo->percorsoFile, richiesta->pathnameFile) == 0 &&
            nodo->tempoUltimaModifica == tempoModifica) {
            aggiungiClienteARichiesta(nodo, richiesta->pidClient);
            pthread_mutex_unlock(&server.mutexListe);
            return;
        }
        nodo = nodo->next;
    }

    // Crea nuova richiesta
    NodoListaRichieste *nuovaRichiesta = creaNodoRichiesta(richiesta, &infoFile);
    if (nuovaRichiesta == NULL) {
        pthread_mutex_unlock(&server.mutexListe);
        return;
    }

    nuovaRichiesta->codiceErrore = codiceErrore;
    if (codiceErrore == 0) {
        nuovaRichiesta->dimensioneFile = infoFile.st_size;
    }

    inserisciRichiestaOrdinata(nuovaRichiesta);
    pthread_cond_signal(&server.condizioneListe);
    pthread_mutex_unlock(&server.mutexListe);
}

NodoListaRichieste* creaNodoRichiesta(struct Richiesta *richiesta, struct stat *infoFile) {
    NodoListaRichieste *nuovaRichiesta = malloc(sizeof(NodoListaRichieste));
    if (nuovaRichiesta == NULL) {
        gestisciErrore("malloc fallita per nuova richiesta", 0);
        return NULL;
    }

    NodoCliente *nuovoCliente = malloc(sizeof(NodoCliente));
    if (nuovoCliente == NULL) {
        free(nuovaRichiesta);
        gestisciErrore("malloc fallita per nuovo cliente", 0);
        return NULL;
    }

    strncpy(nuovaRichiesta->percorsoFile, richiesta->pathnameFile, MAX_LEN_PATH);
    nuovaRichiesta->percorsoFile[MAX_LEN_PATH - 1] = '\0';
    nuovaRichiesta->tempoUltimaModifica = infoFile->st_mtime;
    nuovaRichiesta->clienti = nuovoCliente;
    nuovaRichiesta->next = NULL;
    nuovaRichiesta->codiceErrore = 0;

    nuovoCliente->pidCliente = richiesta->pidClient;
    nuovoCliente->next = NULL;

    return nuovaRichiesta;
}

void aggiungiClienteARichiesta(NodoListaRichieste *richiesta, pid_t pidClient) {
    NodoCliente *nuovoCliente = malloc(sizeof(NodoCliente));
    if (nuovoCliente == NULL) {
        gestisciErrore("malloc fallita per aggiunta cliente", 0);
        return;
    }

    nuovoCliente->pidCliente = pidClient;
    nuovoCliente->next = richiesta->clienti;
    richiesta->clienti = nuovoCliente;
}

void inserisciRichiestaOrdinata(NodoListaRichieste *nuovaRichiesta) {
    NodoListaRichieste **corrente = &server.testaRichiestePendenti;
    NodoListaRichieste *precedente = NULL;

    while (*corrente != NULL && (*corrente)->dimensioneFile <= nuovaRichiesta->dimensioneFile) {
        precedente = *corrente;
        corrente = &(*corrente)->next;
    }

    nuovaRichiesta->next = *corrente;
    *corrente = nuovaRichiesta;
}

void* threadLavoratore(void *arg) {
    int hashCalcolati = 0;

    while (config.serverInEsecuzione) {
        pthread_mutex_lock(&server.mutexListe);

        while (server.testaRichiestePendenti == NULL && config.serverInEsecuzione) {
            pthread_cond_wait(&server.condizioneListe, &server.mutexListe);
        }

        if (!config.serverInEsecuzione) {
            pthread_mutex_unlock(&server.mutexListe);
            break;
        }

        NodoListaRichieste *richiesta = server.testaRichiestePendenti;
        server.testaRichiestePendenti = richiesta->next;

        richiesta->next = server.testaRichiesteInElaborazione;
        server.testaRichiesteInElaborazione = richiesta;

        pthread_mutex_unlock(&server.mutexListe);

        elaboraRichiesta(richiesta);
        hashCalcolati++;
    }

    printf("\n<Server> Lavoratore %ld termina, %d hash SHA256 calcolati", pthread_self(), hashCalcolati);
    return NULL;
}

void elaboraRichiesta(NodoListaRichieste *richiesta) {
    struct Risposta risposta = {0};

    if (richiesta->codiceErrore != 0) {
        risposta.codiceRisposta = richiesta->codiceErrore;
        inviaRisposta(richiesta, &risposta);
        return;
    }

    printf("<Server> Lavoratore %ld: calcolo SHA256 per %s\n", pthread_self(), richiesta->percorsoFile);

    uint8_t hash[SHA256_DIGEST_LENGTH] = {0};

    pthread_mutex_lock(&server.mutexCache);
    NodoVoceCache *voceCache = cercaInCache(richiesta->percorsoFile, richiesta->tempoUltimaModifica);
    pthread_mutex_unlock(&server.mutexCache);

    if (voceCache != NULL) {
        printf("<Server> Lavoratore %ld: cache HIT per %s\n", pthread_self(), richiesta->percorsoFile);
        memcpy(hash, voceCache->hashSha256, SHA256_DIGEST_LENGTH);
    } else {
        printf("<Server> Lavoratore %ld: cache MISS per %s, calcolo SHA256...\n", 
               pthread_self(), richiesta->percorsoFile);

        risposta.codiceRisposta = calcolaHashFile(richiesta->percorsoFile, hash);
        if (risposta.codiceRisposta != 0 && risposta.codiceRisposta != CLOSE_FILE_E) {
            inviaRisposta(richiesta, &risposta);
            return;
        }

        inserisciInCache(richiesta->percorsoFile, richiesta->tempoUltimaModifica, hash);
    }

    // Converti hash in stringa
    for (int i = 0; i < SHA256_DIGEST_LENGTH; i++) {
        sprintf(risposta.hashFile + (i * 2), "%02x", hash[i]);
    }
    risposta.hashFile[DIMENSIONE_HASH_STRINGA - 1] = '\0';

    inviaRisposta(richiesta, &risposta);
}

void inviaRisposta(NodoListaRichieste *richiesta, struct Risposta *risposta) {
    pthread_mutex_lock(&server.mutexListe);

    NodoListaRichieste **corrente = &server.testaRichiesteInElaborazione;
    while (*corrente != NULL && *corrente != richiesta) {
        corrente = &(*corrente)->next;
    }
    
    if (*corrente != NULL) {
        *corrente = richiesta->next;
    }

    pthread_mutex_unlock(&server.mutexListe);

    // Invia risposta a tutti i client
    NodoCliente *cliente = richiesta->clienti;
    while (cliente != NULL) {
        inviaRispostaACliente(risposta, cliente->pidCliente);
        NodoCliente *temp = cliente;
        cliente = cliente->next;
        free(temp);
    }

    free(richiesta);
}

void inviaRispostaACliente(struct Risposta *risposta, pid_t pidClient) {
    char percorsoFifoClient[256];
    snprintf(percorsoFifoClient, sizeof(percorsoFifoClient), "%s%d", 
             config.basePercorsoFifoClient, pidClient);

    printf("<Server> Lavoratore %ld: Invio risposta al client PID %d...\n", 
           pthread_self(), pidClient);

    int fifoClient = open(percorsoFifoClient, O_WRONLY);
    if (fifoClient == -1) {
        gestisciErrore("impossibile aprire FIFO client", 0);
        return;
    }

    if (write(fifoClient, risposta, sizeof(struct Risposta)) != sizeof(struct Risposta)) {
        gestisciErrore("impossibile scrivere su FIFO client", 0);
    }

    close(fifoClient);
}

unsigned int calcolaHashCache(const char *percorso, time_t tempoModifica) {
    unsigned int hash = 5381;
    int c;

    while ((c = *percorso++)) {
        hash = ((hash << 5) + hash) + c;
    }

    hash = ((hash << 5) + hash) + (unsigned int)tempoModifica;
    return hash % DIMENSIONE_CACHE;
}

NodoVoceCache* cercaInCache(const char *percorsoFile, time_t tempoModifica) {
    unsigned int indice = calcolaHashCache(percorsoFile, tempoModifica);
    NodoVoceCache *voce = server.cache[indice];

    while (voce != NULL) {
        if (strcmp(voce->percorsoFile, percorsoFile) == 0 &&
            voce->tempoUltimaModifica == tempoModifica) {
            return voce;
        }
        voce = voce->next;
    }

    return NULL;
}

void inserisciInCache(const char *percorsoFile, time_t tempoModifica, const uint8_t *hashSha256) {
    unsigned int indice = calcolaHashCache(percorsoFile, tempoModifica);
    
    NodoVoceCache *nuovaVoce = malloc(sizeof(NodoVoceCache));
    if (nuovaVoce == NULL) {
        gestisciErrore("malloc fallita per voce cache", 0);
        return;
    }

    strncpy(nuovaVoce->percorsoFile, percorsoFile, MAX_LEN_PATH - 1);
    nuovaVoce->percorsoFile[MAX_LEN_PATH - 1] = '\0';
    nuovaVoce->tempoUltimaModifica = tempoModifica;
    memcpy(nuovaVoce->hashSha256, hashSha256, SHA256_DIGEST_LENGTH);

    pthread_mutex_lock(&server.mutexCache);
    nuovaVoce->next = server.cache[indice];
    server.cache[indice] = nuovaVoce;
    pthread_mutex_unlock(&server.mutexCache);
}

short calcolaHashFile(const char *nomeFile, uint8_t *hash) {
    SHA256_CTX contesto;
    SHA256_Init(&contesto);

    char buffer[DIMENSIONE_BUFFER];
    int file = open(nomeFile, O_RDONLY);

    if (file == -1) {
        return OPEN_FILE_E;
    }

    ssize_t byteLetti;
    while ((byteLetti = read(file, buffer, sizeof(buffer))) > 0) {
        SHA256_Update(&contesto, (uint8_t *)buffer, byteLetti);
    }

    if (byteLetti < 0) {
        close(file);
        return READ_FILE_E;
    }

    SHA256_Final(hash, &contesto);
    close(file);

    return 0;
}

void puliziaCache(void) {
    pthread_mutex_lock(&server.mutexCache);
    
    for (int i = 0; i < DIMENSIONE_CACHE; i++) {
        NodoVoceCache *voce = server.cache[i];
        while (voce != NULL) {
            NodoVoceCache *next = voce->next;
            free(voce);
            voce = next;
        }
        server.cache[i] = NULL;
    }
    
    pthread_mutex_unlock(&server.mutexCache);
}

void avviaPoolThread(void) {
    config.dimensionePoolThread = sysconf(_SC_NPROCESSORS_ONLN) - 1;
    
    if (config.dimensionePoolThread >= MASSIMO_THREAD) {
        config.dimensionePoolThread = MASSIMO_THREAD - 1;
    }
    if (config.dimensionePoolThread < 1) {
        config.dimensionePoolThread = 1;
    }

    printf("<Server> Creazione %ld thread lavoratori\n", config.dimensionePoolThread);

    for (int i = 0; i < config.dimensionePoolThread; i++) {
        if (pthread_create(&server.threadLavoratori[i], NULL, threadLavoratore, NULL) != 0) {
            errExit("pthread_create fallita");
        }
    }
}

void gestisciRichiesteClient(void) {
    struct Richiesta richiesta;

    while (config.serverInEsecuzione) {
        ssize_t byteLetti = read(config.descrittoreFifoServer, &richiesta, sizeof(struct Richiesta));

        if (byteLetti == -1) {
            if (config.serverInEsecuzione) {
                printf("<Server> Errore nella lettura dalla FIFO\n");
            }
            break;
        } else if (byteLetti != sizeof(struct Richiesta)) {
            printf("<Server> Richiesta incompleta ricevuta\n");
            continue;
        }

        printf("<Server> Ricevuto %s dal client %d\n", richiesta.pathnameFile, richiesta.pidClient);
        gestisciNuovaRichiesta(&richiesta);
    }
}

void gestisciErrore(const char *messaggio, int codiceErrore) {
    fprintf(stderr, "<Server> Errore: %s\n", messaggio);
    if (codiceErrore != 0) {
        errno = codiceErrore;
        perror("Dettaglio errore");
    }
}

void quitServer(void) {
    config.serverInEsecuzione = 0;
    pthread_cond_broadcast(&server.condizioneListe);

    for (int i = 0; i < config.dimensionePoolThread; i++) {
        pthread_join(server.threadLavoratori[i], NULL);
    }

    printf("\n<Server> Pulizia della cache\n");
    puliziaCache();

    if (config.descrittoreFifoServer != -1) close(config.descrittoreFifoServer);
    if (config.descrittoreFifoServerExtra != -1) close(config.descrittoreFifoServerExtra);

    unlink(config.percorsoFifoServer);

    pthread_mutex_destroy(&server.mutexListe);
    pthread_cond_destroy(&server.condizioneListe);
    pthread_mutex_destroy(&server.mutexCache);

    _exit(0);
}

int main(int argc, char *argv[]) {
    printf("<Server> Inizializzazione...\n");
    
    inizializzaServer();

    if (mkfifo(config.percorsoFifoServer, 0666) == -1) {
        errExit("mkfifo fallita");
    }

    printf("<Server> FIFO %s creata!\n", config.percorsoFifoServer);

    signal(SIGINT, (void (*)(int))quitServer);
    avviaPoolThread();

    printf("<Server> In attesa di connessioni client...\n");
    
    config.descrittoreFifoServer = open(config.percorsoFifoServer, O_RDONLY);
    if (config.descrittoreFifoServer == -1) {
        errExit("open FIFO server fallita");
    }

    config.descrittoreFifoServerExtra = open(config.percorsoFifoServer, O_WRONLY);
    if (config.descrittoreFifoServerExtra == -1) {
        errExit("open FIFO server extra fallita");
    }

    gestisciRichiesteClient();
    quitServer();

    return 0;
}