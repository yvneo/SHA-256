#ifndef _RICHIESTA_RISPOSTA_ERRORI_HH
#define _RICHIESTA_RISPOSTA_ERRORI_HH

#include <sys/types.h>

#define MAX_LEN_PATH 256

#define STAT_FILE_E -1
#define OPEN_FILE_E -2
#define READ_FILE_E -3
#define WRITE_FILE_E -4
#define CLOSE_FILE_E -5

typedef struct {
    int codiceErrore;
    const char *messaggioErrore;
} Errore; 

static const Errore tabellaErrori[] = {
    {STAT_FILE_E, "Errore: il server non è riuscito a ottenere le informazioni sul file"},
    {OPEN_FILE_E, "Errore: il server non è riuscito ad aprire il file"},
    {READ_FILE_E, "Errore: il server non è riuscito a leggere dal file"},
    {WRITE_FILE_E, "Errore: il server non è riuscito a scrivere nel file"},
    {CLOSE_FILE_E, "Errore: il server non è riuscito a chiudere il file correttamente"},
};

const char *getErrorMessage(int codiceErrore); 

struct Richiesta{
    pid_t pidClient;
    char pathnameFile[MAX_LEN_PATH];

}; 

struct Risposta{
    short codiceRisposta;
    char hashFile[65];  
}; 


#endif
