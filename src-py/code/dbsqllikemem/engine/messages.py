"""Localized messages for native provider errors."""

from __future__ import annotations

from threading import local


_STATE = local()
_LOCALE = "pt"

_MESSAGES: dict[str, dict[str, str]] = {
    "pt": {
        "duplicate_key": "Entrada duplicada '{value}' para a chave '{key}'",
        "unknown_column": "Coluna desconhecida '{column}'",
        "column_cannot_be_null": "A coluna '{column}' não pode ser nula",
        "foreign_key_fails": "Não é possível adicionar ou atualizar uma linha filha: a restrição de chave estrangeira falhou ({column} → {table})",
        "referenced_row": "Não é possível excluir ou atualizar uma linha pai: a restrição de chave estrangeira falhou (filho referenciando '{table}')",
        "data_too_long": "Dados longos demais para a coluna '{column}'",
        "data_truncated": "Dados truncados para a coluna '{column}'",
        "table_already_exists": "A tabela '{table}' já existe.",
        "table_does_not_exist": "A tabela '{table}' não existe.",
        "column_already_exists": "Coluna '{column}' já existe em '{table}'.",
        "invalid_create_table": "Instrução CREATE TABLE inválida.",
        "column_count_mismatch": "A quantidade de colunas não corresponde à lista do SELECT.",
        "string_size_required": "Tamanho do campo é obrigatório para o tipo String.",
        "decimal_places_required": "DbType '{db_type}' exige que decimalPlaces seja informado.",
        "duplicate_enum_items": "Existem itens de enum duplicados.",
        "parameter_not_found": "Parâmetro {name} não encontrado.",
    },
    "en": {
        "duplicate_key": "Duplicate entry '{value}' for key '{key}'",
        "unknown_column": "Unknown column '{column}'",
        "column_cannot_be_null": "Column '{column}' cannot be null",
        "foreign_key_fails": "Cannot add or update a child row: a foreign key constraint fails ({column} -> {table})",
        "referenced_row": "Cannot delete or update a parent row: a foreign key constraint fails (child referencing '{table}')",
        "data_too_long": "Data too long for column '{column}'",
        "data_truncated": "Data truncated for column '{column}'",
        "table_already_exists": "Table '{table}' already exists.",
        "table_does_not_exist": "Table '{table}' does not exist.",
        "column_already_exists": "Column '{column}' already exists in '{table}'.",
        "invalid_create_table": "Invalid CREATE TABLE statement.",
        "column_count_mismatch": "Column count does not match the SELECT list.",
        "string_size_required": "Size is required for String columns.",
        "decimal_places_required": "DbType '{db_type}' requires decimalPlaces.",
        "duplicate_enum_items": "Enum items are duplicated.",
        "parameter_not_found": "Parameter {name} was not found.",
    },
    "es": {
        "duplicate_key": "Entrada duplicada '{value}' para la clave '{key}'",
        "unknown_column": "Columna desconocida '{column}'",
        "column_cannot_be_null": "La columna '{column}' no puede ser nula",
        "foreign_key_fails": "No se puede agregar o actualizar una fila hija: falló la clave foránea ({column} -> {table})",
        "referenced_row": "No se puede eliminar o actualizar una fila padre: falló la clave foránea (hijo referencia '{table}')",
        "data_too_long": "Datos demasiado largos para la columna '{column}'",
        "data_truncated": "Datos truncados para la columna '{column}'",
        "table_already_exists": "La tabla '{table}' ya existe.",
        "table_does_not_exist": "La tabla '{table}' no existe.",
        "column_already_exists": "La columna '{column}' ya existe en '{table}'.",
        "invalid_create_table": "Instrucción CREATE TABLE inválida.",
        "column_count_mismatch": "La cantidad de columnas no coincide con la lista SELECT.",
        "string_size_required": "El tamaño es obligatorio para columnas String.",
        "decimal_places_required": "DbType '{db_type}' requiere decimalPlaces.",
        "duplicate_enum_items": "Hay elementos de enum duplicados.",
        "parameter_not_found": "No se encontró el parámetro {name}.",
    },
    "fr": {
        "duplicate_key": "Entrée en double '{value}' pour la clé '{key}'",
        "unknown_column": "Colonne inconnue '{column}'",
        "column_cannot_be_null": "La colonne '{column}' ne peut pas être nulle",
        "foreign_key_fails": "Impossible d'ajouter ou de modifier une ligne enfant : contrainte de clé étrangère ({column} -> {table})",
        "referenced_row": "Impossible de supprimer ou de modifier une ligne parent : clé étrangère référencée par '{table}'",
        "data_too_long": "Données trop longues pour la colonne '{column}'",
        "data_truncated": "Données tronquées pour la colonne '{column}'",
        "table_already_exists": "La table '{table}' existe déjà.",
        "table_does_not_exist": "La table '{table}' n'existe pas.",
        "column_already_exists": "La colonne '{column}' existe déjà dans '{table}'.",
        "invalid_create_table": "Instruction CREATE TABLE invalide.",
        "column_count_mismatch": "Le nombre de colonnes ne correspond pas à la liste SELECT.",
        "string_size_required": "La taille est obligatoire pour les colonnes String.",
        "decimal_places_required": "DbType '{db_type}' exige decimalPlaces.",
        "duplicate_enum_items": "Des éléments d'enum sont dupliqués.",
        "parameter_not_found": "Paramètre {name} introuvable.",
    },
    "it": {
        "duplicate_key": "Voce duplicata '{value}' per la chiave '{key}'",
        "unknown_column": "Colonna sconosciuta '{column}'",
        "column_cannot_be_null": "La colonna '{column}' non può essere nulla",
        "foreign_key_fails": "Impossibile aggiungere o aggiornare una riga figlia: vincolo di chiave esterna ({column} -> {table})",
        "referenced_row": "Impossibile eliminare o aggiornare una riga padre: chiave esterna referenziata da '{table}'",
        "data_too_long": "Dati troppo lunghi per la colonna '{column}'",
        "data_truncated": "Dati troncati per la colonna '{column}'",
        "table_already_exists": "La tabella '{table}' esiste già.",
        "table_does_not_exist": "La tabella '{table}' non esiste.",
        "column_already_exists": "La colonna '{column}' esiste già in '{table}'.",
        "invalid_create_table": "Istruzione CREATE TABLE non valida.",
        "column_count_mismatch": "Il numero di colonne non corrisponde alla lista SELECT.",
        "string_size_required": "La dimensione è obbligatoria per le colonne String.",
        "decimal_places_required": "DbType '{db_type}' richiede decimalPlaces.",
        "duplicate_enum_items": "Gli elementi enum sono duplicati.",
        "parameter_not_found": "Parametro {name} non trovato.",
    },
    "de": {
        "duplicate_key": "Doppelter Eintrag '{value}' für Schlüssel '{key}'",
        "unknown_column": "Unbekannte Spalte '{column}'",
        "column_cannot_be_null": "Spalte '{column}' darf nicht null sein",
        "foreign_key_fails": "Untergeordnete Zeile kann nicht hinzugefügt oder aktualisiert werden: Fremdschlüssel ({column} -> {table})",
        "referenced_row": "Übergeordnete Zeile kann nicht gelöscht oder aktualisiert werden: referenziert von '{table}'",
        "data_too_long": "Daten zu lang für Spalte '{column}'",
        "data_truncated": "Daten für Spalte '{column}' abgeschnitten",
        "table_already_exists": "Tabelle '{table}' existiert bereits.",
        "table_does_not_exist": "Tabelle '{table}' existiert nicht.",
        "column_already_exists": "Spalte '{column}' existiert bereits in '{table}'.",
        "invalid_create_table": "Ungültige CREATE TABLE-Anweisung.",
        "column_count_mismatch": "Die Spaltenanzahl entspricht nicht der SELECT-Liste.",
        "string_size_required": "Für String-Spalten ist eine Größe erforderlich.",
        "decimal_places_required": "DbType '{db_type}' erfordert decimalPlaces.",
        "duplicate_enum_items": "Enum-Elemente sind doppelt vorhanden.",
        "parameter_not_found": "Parameter {name} wurde nicht gefunden.",
    },
}


def normalize_locale(locale: str | None) -> str:
    """Return a supported locale code, defaulting to Portuguese."""

    if not locale:
        return "pt"
    key = locale.replace("_", "-").split("-")[0].casefold()
    return key if key in _MESSAGES else "pt"


def get_locale() -> str:
    """Return the locale active for the current execution context."""

    return getattr(_STATE, "locale", _LOCALE)


def set_locale(locale: str | None) -> str:
    """Set the active locale and return the normalized code."""

    resolved = normalize_locale(locale)
    _STATE.locale = resolved
    return resolved


def message(message_key: str, **values: object) -> str:
    """Format one localized message."""

    catalog = _MESSAGES.get(get_locale(), _MESSAGES["pt"])
    template = catalog.get(message_key) or _MESSAGES["pt"].get(message_key) or message_key
    return template.format(**values)


__all__ = [
    "get_locale",
    "message",
    "normalize_locale",
    "set_locale",
]
