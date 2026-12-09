"""Catalog SQL for mysql, ported from SqlMetadataQueryFactory.cs."""

QUERIES = {
    'list_objects': r'''
SELECT TABLE_SCHEMA AS `SchemaName`
       , TABLE_NAME AS ObjectName
       , CASE TABLE_TYPE
         WHEN 'BASE TABLE' THEN 'Table'
         WHEN 'VIEW' THEN 'View'
         WHEN 'SEQUENCE' THEN 'Sequence'
         ELSE TABLE_TYPE
         END AS `ObjectType`
    FROM INFORMATION_SCHEMA.TABLES
   WHERE TABLE_SCHEMA = @databaseName
   UNION ALL
  SELECT ROUTINE_SCHEMA AS `SchemaName`
       , ROUTINE_NAME AS `ObjectName`
       , CASE ROUTINE_TYPE
         WHEN 'FUNCTION' THEN 'Function'
         ELSE 'Procedure'
         END AS `ObjectType`
    FROM INFORMATION_SCHEMA.ROUTINES
   WHERE ROUTINE_SCHEMA = @databaseName
ORDER BY SchemaName, ObjectType, ObjectName;
''',
    'object_columns': r'''
SELECT COLUMN_NAME AS `ColumnName`
       , DATA_TYPE AS `DataType`
       , ORDINAL_POSITION AS `Ordinal`
       , IS_NULLABLE AS `IsNullable`
       , EXTRA AS `Extra`
       , COLUMN_DEFAULT AS `DefaultValue`
       , CHARACTER_MAXIMUM_LENGTH AS `CharMaxLen`
       , NUMERIC_PRECISION AS `NumPrecision`
       , NUMERIC_SCALE AS `NumScale`
       , COLUMN_TYPE AS `ColumnType`
       , GENERATION_EXPRESSION AS `ColumnGenerated`
    FROM INFORMATION_SCHEMA.COLUMNS
   WHERE TABLE_SCHEMA = @schemaName
     AND TABLE_NAME = @objectName
ORDER BY ORDINAL_POSITION;
''',
    'primary_key': r'''
SELECT COLUMN_NAME AS `ColumnName`
    FROM INFORMATION_SCHEMA.STATISTICS
   WHERE TABLE_SCHEMA=@schemaName
     AND TABLE_NAME=@objectName
     AND INDEX_NAME='PRIMARY'
ORDER BY SEQ_IN_INDEX;
''',
    'indexes': r'''
SELECT INDEX_NAME AS `IndexName`
       , NON_UNIQUE AS `NonUnique`
       , COLUMN_NAME AS `ColumnName`
       , SEQ_IN_INDEX AS `Seq`
    FROM INFORMATION_SCHEMA.STATISTICS
   WHERE TABLE_SCHEMA=@schemaName
     AND TABLE_NAME=@objectName
ORDER BY INDEX_NAME, SEQ_IN_INDEX;
''',
    'foreign_keys': r'''
SELECT KCU.COLUMN_NAME AS `ColumnName`
     , KCU.CONSTRAINT_NAME AS ConstraintName
     , KCU.ORDINAL_POSITION AS Seq
     , KCU.REFERENCED_TABLE_SCHEMA AS RefSchema
     , KCU.REFERENCED_TABLE_NAME AS `RefTable`
     , KCU.REFERENCED_COLUMN_NAME AS `RefColumn`
  FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE KCU
 WHERE KCU.TABLE_SCHEMA=@schemaName
   AND KCU.TABLE_NAME=@objectName
   AND KCU.REFERENCED_TABLE_NAME IS NOT NULL
 ORDER BY KCU.CONSTRAINT_NAME
        , KCU.ORDINAL_POSITION;
''',
    'triggers': r'''
SELECT TRIGGER_NAME AS `TriggerName`
  FROM INFORMATION_SCHEMA.TRIGGERS
 WHERE TRIGGER_SCHEMA=@schemaName
   AND EVENT_OBJECT_TABLE=@objectName
 ORDER BY TRIGGER_NAME;
''',
    'sequence_metadata': r'''
SELECT '' AS StartValue, '' AS IncrementBy, '' AS CurrentValue WHERE 1=0;
''',
    'routine_metadata': r'''
SELECT ROUTINE_SCHEMA AS SchemaName
     , ROUTINE_NAME AS ObjectName
     , ROUTINE_TYPE AS RoutineType
     , DATA_TYPE AS ReturnTypeSql
     , ROUTINE_DEFINITION AS BodySql
  FROM INFORMATION_SCHEMA.ROUTINES
 WHERE ROUTINE_SCHEMA=@schemaName
   AND ROUTINE_NAME=@objectName;
''',
    'routine_parameters': r'''
SELECT SPECIFIC_SCHEMA AS SchemaName
     , SPECIFIC_NAME AS ObjectName
     , COALESCE(NULLIF(PARAMETER_NAME, ''), CONCAT(SPECIFIC_NAME, '_return')) AS ParameterName
     , CASE
         WHEN ORDINAL_POSITION = 0 THEN 'RETURN'
         ELSE COALESCE(PARAMETER_MODE, 'IN')
       END AS ParameterMode
     , DATA_TYPE AS DataType
     , ORDINAL_POSITION AS Ordinal
     , '' AS DefaultValue
     , CASE WHEN ORDINAL_POSITION = 0 THEN 'NO' ELSE 'YES' END AS IsNullable
     , CHARACTER_MAXIMUM_LENGTH AS CharMaxLen
     , NUMERIC_PRECISION AS NumPrecision
     , NUMERIC_SCALE AS NumScale
     , CASE WHEN COALESCE(PARAMETER_MODE, '') LIKE '%VARIADIC%' THEN '1' ELSE '0' END AS IsVariadic
     , '0' AS IsOrderByClause
     , '0' AS IsFrameClause
  FROM INFORMATION_SCHEMA.PARAMETERS
 WHERE SPECIFIC_SCHEMA=@schemaName
   AND SPECIFIC_NAME=@objectName
 ORDER BY ORDINAL_POSITION;
''',
}
