#!/bin/bash

###############################################################################
# Script de test rapide de la configuration
# Vérifie que tout est correctement configuré
###############################################################################

set -e
set -o pipefail

_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$_SCRIPT_DIR/../lib/colors.sh"
# Surcharge : format [✓]/[✗] spécifique à ce script
log_success() { echo -e "${GREEN}[✓]${NC} $1"; }
log_error()   { echo -e "${RED}[✗]${NC} $1"; }

# Ne garde que depuis la premiere ligne qui ressemble a du JSON jusqu'a la fin — meme fix que
# manage.sh/diagnose.sh : evite que le bruit structlog residuel fasse echouer jq en silence.
_extract_json_payload() {
    sed -n '/^[[:space:]]*[][{]/,$p'
}

DOCKER_CMD="docker-compose"
if ! command -v docker-compose &> /dev/null; then
    DOCKER_CMD="docker compose"
fi

PASSED=0
FAILED=0

test_check() {
    local name=$1
    local cmd=$2

    # ((PASSED+=1)) et non ((PASSED++)) : le post-incrément s'évalue à l'ANCIENNE valeur (0 au
    # premier appel), donc a un statut de sortie "faux" sous set -e — tuait le script en silence
    # dès le premier test réussi (constaté en test réel : le script s'arrêtait net après
    # "Service airflow-apiserver en cours", sans aucun message d'erreur).
    # Pas de "return 1" sur échec : tous les appels de test_check sont des instructions nues (pas
    # de if/while/&&), donc un retour non nul tuerait aussi le script au premier test QUI ECHOUE
    # REELEMENT sous set -e — annulant tout l'interet d'un script censé lister TOUS les echecs.
    # Rien n'utilise la valeur de retour de test_check (verifie par grep sur tous les appels).
    if bash -c "$cmd" >/dev/null 2>&1; then
        log_success "$name"
        ((PASSED+=1))
    else
        log_error "$name"
        ((FAILED+=1))
    fi
}

cat << "EOF"
╔═══════════════════════════════════════════════════════════════╗
║                                                               ║
║               Test Rapide Configuration Airflow               ║
║                                                               ║
╚═══════════════════════════════════════════════════════════════╝

EOF

log_info "Exécution des tests..."
echo ""

# Services
log_info "=== Services ==="
test_check "Service airflow-apiserver en cours" "$DOCKER_CMD ps | grep -q 'airflow-apiserver.*Up'"
test_check "Service airflow-scheduler en cours" "$DOCKER_CMD ps | grep -q 'airflow-scheduler.*Up'"
test_check "Service postgres en cours" "$DOCKER_CMD ps | grep -q 'postgres.*Up'"
test_check "Service postgres-data en cours" "$DOCKER_CMD ps | grep -q 'postgres-data.*Up'"

echo ""
log_info "=== API ==="
test_check "API Airflow accessible" "curl -s http://localhost:8080/api/v2/version | grep -q version"

# Fetch variables et connexions une seule fois (évite 6 docker exec séparés)
_vars_json=$($DOCKER_CMD exec -T -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR airflow-apiserver airflow variables list --output json 2>/dev/null | _extract_json_payload || echo "[]")
_conns_json=$($DOCKER_CMD exec -T -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR airflow-apiserver airflow connections list --output json 2>/dev/null | _extract_json_payload || echo "[]")
export _vars_json _conns_json

echo ""
log_info "=== Variables Critiques ==="
test_check "Variable 'universite' existe" \
    "printf '%s' \"\$_vars_json\" | jq -e --arg v universite '.[] | select(.key == \$v)' >/dev/null 2>&1"
test_check "Variable 'api_endpoint_admin' existe" \
    "printf '%s' \"\$_vars_json\" | jq -e --arg v api_endpoint_admin '.[] | select(.key == \$v)' >/dev/null 2>&1"
test_check "Variable 'api_endpoint_table' existe" \
    "printf '%s' \"\$_vars_json\" | jq -e --arg v api_endpoint_table '.[] | select(.key == \$v)' >/dev/null 2>&1"
test_check "Variable 'amue_import_batch_size' existe" \
    "printf '%s' \"\$_vars_json\" | jq -e --arg v amue_import_batch_size '.[] | select(.key == \$v)' >/dev/null 2>&1"

echo ""
log_info "=== Connexions ==="
test_check "Connexion 'oauth_api' existe" \
    "printf '%s' \"\$_conns_json\" | jq -e --arg c oauth_api '.[] | select(.conn_id == \$c)' >/dev/null 2>&1"
test_check "Connexion 'postgres_data' existe" \
    "printf '%s' \"\$_conns_json\" | jq -e --arg c postgres_data '.[] | select(.conn_id == \$c)' >/dev/null 2>&1"

echo ""
log_info "=== Base de Données ==="
test_check "Base Airflow accessible" "$DOCKER_CMD exec -T postgres pg_isready -q"
test_check "Base Data accessible" "$DOCKER_CMD exec -T postgres-data pg_isready -q"

echo ""
log_info "=== DAGs ==="
test_check "DAG AMUE détecté" "$DOCKER_CMD exec -T -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR airflow-apiserver airflow dags list 2>/dev/null | grep -q amue"

cat << EOF

╔═══════════════════════════════════════════════════════════════╗
║                          RÉSULTATS                            ║
╚═══════════════════════════════════════════════════════════════╝

EOF

log_info "Tests réussis : ${GREEN}$PASSED${NC}"
log_info "Tests échoués : ${RED}$FAILED${NC}"

echo ""

if [ $FAILED -eq 0 ]; then
    # echo -e separe : "cat << EOF" ne traite pas les echappements \033 (contrairement a
    # echo -e) et affichait donc "\033[0;32m" en texte brut au lieu d'une vraie couleur.
    echo -e "${GREEN}✓ Tous les tests sont passés !${NC}"
    cat << EOF

Votre installation est correcte. Vous pouvez :

1. Accéder à l'interface : http://localhost:8080
   - Username: airflow
   - Password: airflow

2. Déclencher un import :
   ./manage.sh trigger amue_multi_table_import

3. Voir les logs :
   ./manage.sh logs scheduler

EOF
    exit 0
else
    # echo -e separe : meme raison que la branche succes ci-dessus.
    echo -e "${RED}✗ Certains tests ont échoué${NC}"
    cat << EOF

Recommandations :

1. Vérifier le diagnostic complet :
   ./manage.sh diagnose

2. Corriger la configuration :
   ./manage.sh fix

3. Redémarrer si nécessaire :
   ./manage.sh restart
   sleep 60
   ./manage.sh fix

4. Consulter la documentation :
   cat TROUBLESHOOTING_CONFIG.md

EOF
    exit 1
fi