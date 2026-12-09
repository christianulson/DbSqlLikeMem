"""Catalog SQL for mariadb, ported from SqlMetadataQueryFactory.cs."""

from .mysql import QUERIES as MYSQL_QUERIES


QUERIES = {
    **MYSQL_QUERIES,
    'list_objects': r'''
SELECT TABLE_SCHEMA AS `SchemaName`
       , TABLE_NAME AS ObjectName
       , CASE TABLE_TYPE
         WHEN 'BASE TABLE' THEN 'Table'
         WHEN 'VIEW' THEN 'View'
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
   UNION ALL
  SELECT TABLE_SCHEMA AS `SchemaName`
       , TABLE_NAME AS `ObjectName`
       , 'Sequence' AS `ObjectType`
    FROM INFORMATION_SCHEMA.TABLES
   WHERE TABLE_SCHEMA = @databaseName
     AND TABLE_TYPE = 'SEQUENCE'

ORDER BY SchemaName, ObjectType, ObjectName;
''',
    'sequence_metadata': r'''
SELECT SEQUENCE_SCHEMA AS SchemaName
     , SEQUENCE_NAME AS ObjectName
     , CAST(START_VALUE AS CHAR) AS StartValue
     , CAST(INCREMENT AS CHAR) AS IncrementBy
     , CAST(NULL AS CHAR) AS CurrentValue
  FROM INFORMATION_SCHEMA.SEQUENCES
 WHERE SEQUENCE_SCHEMA = @schemaName
   AND SEQUENCE_NAME = @objectName;
''',
}
