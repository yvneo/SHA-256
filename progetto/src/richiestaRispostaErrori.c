#include "richiestaRispostaErrori.h"

const size_t tabellaSize = sizeof(tabellaErrori) / sizeof(tabellaErrori[0]);

const char *getErrorMessage(int codiceErrore) {
    for (size_t i = 0; i < tabellaSize; i++) {
        if (tabellaErrori[i].codiceErrore == codiceErrore) {
            return tabellaErrori[i].messaggioErrore;
        }
    }
    return "Errore sconosciuto";
}