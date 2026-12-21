
#!/bin/bash

# 1. Controllo dei parametri in ingresso
# Verifichiamo che l'utente abbia fornito esattamente due parametri:
# la directory da analizzare e il file di destinazione.
if [ "$#" -ne 2 ]; then
    echo "Errore: Numero di argomenti errato."
    echo "Uso: $0 <directory_di_input> <file_di_output.txt>"
    exit 1
fi

DIR_INPUT="$1"
FILE_OUTPUT="$2"

# 2. Controllo dell'esistenza della directory
# Prima di procedere, ci assicuriamo che il percorso fornito sia effettivamente una directory valida.
if [ ! -d "$DIR_INPUT" ]; then
    echo "Errore: La directory '$DIR_INPUT' non esiste o non è una directory valida."
    exit 1
fi

# 3. Preparazione del file di output
# Svuotiamo il file di output se esiste già, oppure lo creiamo vuoto.
# Questo evita di accodare dati a vecchie esecuzioni dello script.
> "$FILE_OUTPUT"

echo "Inizio la scansione della directory '$DIR_INPUT' e delle sue sottodirectory..."

# 4. Ricerca e concatenazione dei file
# - `find "$DIR_INPUT" -type f`: cerca solo i file regolari (ignorando directory, link simbolici, ecc.)
# - `-exec cat {} +`: prende tutti i file trovati e li passa al comando 'cat' in blocco per leggerli
# - `>> "$FILE_OUTPUT"`: reindirizza l'output (il contenuto dei file) aggiungendolo al file di destinazione
# - `2>/dev/null`: nasconde eventuali messaggi di errore (es. permessi negati su alcuni file)
find "$DIR_INPUT" -type f -name *.py -exec cat {} + >> "$FILE_OUTPUT" 2>/dev/null

echo "Operazione completata con successo!"
echo "Tutto il contenuto è stato salvato in: $FILE_OUTPUT"
