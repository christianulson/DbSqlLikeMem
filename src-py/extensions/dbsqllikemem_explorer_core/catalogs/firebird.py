"""Catalog SQL for firebird, ported from SqlMetadataQueryFactory.cs."""

QUERIES = {
    'list_objects': r'''
SELECT src.SchemaName
     , src.ObjectName
     , src.ObjectType
  FROM (
SELECT '' AS SchemaName
     , TRIM(r.RDB$RELATION_NAME) AS ObjectName
     , 'Table' AS ObjectType
  FROM RDB$RELATIONS r
 WHERE COALESCE(r.RDB$SYSTEM_FLAG, 0) = 0
   AND r.RDB$VIEW_BLR IS NULL

UNION ALL
SELECT '' AS SchemaName
     , TRIM(r.RDB$RELATION_NAME) AS ObjectName
     , 'View' AS ObjectType
  FROM RDB$RELATIONS r
 WHERE COALESCE(r.RDB$SYSTEM_FLAG, 0) = 0
   AND r.RDB$VIEW_BLR IS NOT NULL

UNION ALL
SELECT '' AS SchemaName
     , TRIM(p.RDB$PROCEDURE_NAME) AS ObjectName
     , 'Procedure' AS ObjectType
  FROM RDB$PROCEDURES p
 WHERE 1=1

UNION ALL
SELECT '' AS SchemaName
     , TRIM(f.RDB$FUNCTION_NAME) AS ObjectName
     , 'Function' AS ObjectType
  FROM RDB$FUNCTIONS f
 WHERE 1=1

  ) src
 ORDER BY src.SchemaName, src.ObjectType, src.ObjectName;
''',
    'object_columns': r'''
SELECT TRIM(rf.RDB$FIELD_NAME) AS ColumnName
     , f.RDB$FIELD_TYPE AS DataType
     , rf.RDB$FIELD_POSITION AS Ordinal
     , CASE WHEN COALESCE(rf.RDB$NULL_FLAG, 0) = 0 THEN 'YES' ELSE 'NO' END AS IsNullable
     , '' AS Extra
     , CAST(NULL AS VARCHAR(1)) AS DefaultValue
     , f.RDB$CHARACTER_LENGTH AS CharMaxLen
     , f.RDB$FIELD_PRECISION AS NumPrecision
     , f.RDB$FIELD_SCALE AS NumScale
     , '' AS ColumnType
     , '' AS ColumnGenerated
  FROM RDB$RELATION_FIELDS rf
  JOIN RDB$FIELDS f ON f.RDB$FIELD_NAME = rf.RDB$FIELD_SOURCE
 WHERE TRIM(rf.RDB$RELATION_NAME) = @objectName
 ORDER BY rf.RDB$FIELD_POSITION;
''',
    'primary_key': r'''
SELECT TRIM(seg.RDB$FIELD_NAME) AS ColumnName
  FROM RDB$RELATION_CONSTRAINTS rc
  JOIN RDB$INDICES i ON i.RDB$INDEX_NAME = rc.RDB$INDEX_NAME
  JOIN RDB$INDEX_SEGMENTS seg ON seg.RDB$INDEX_NAME = i.RDB$INDEX_NAME
 WHERE COALESCE(i.RDB$SYSTEM_FLAG, 0) = 0
   AND rc.RDB$CONSTRAINT_TYPE = 'PRIMARY KEY'
   AND TRIM(rc.RDB$RELATION_NAME) = @objectName
 ORDER BY seg.RDB$FIELD_POSITION;
''',
    'indexes': r'''
SELECT TRIM(i.RDB$INDEX_NAME) AS IndexName
     , CASE WHEN COALESCE(i.RDB$UNIQUE_FLAG, 0) = 1 THEN '1' ELSE '0' END AS IsUnique
     , TRIM(seg.RDB$FIELD_NAME) AS ColumnName
     , seg.RDB$FIELD_POSITION AS Seq
  FROM RDB$INDICES i
  JOIN RDB$INDEX_SEGMENTS seg ON seg.RDB$INDEX_NAME = i.RDB$INDEX_NAME
  LEFT JOIN RDB$RELATION_CONSTRAINTS rc ON rc.RDB$INDEX_NAME = i.RDB$INDEX_NAME
 WHERE COALESCE(i.RDB$SYSTEM_FLAG, 0) = 0
   AND rc.RDB$INDEX_NAME IS NULL
   AND TRIM(i.RDB$RELATION_NAME) = @objectName
 ORDER BY i.RDB$INDEX_NAME, seg.RDB$FIELD_POSITION;
''',
    'foreign_keys': r'''
SELECT '' AS ColumnName, '' AS RefTable, '' AS RefColumn FROM RDB$DATABASE WHERE 1=0;
''',
    'triggers': r'''
SELECT '' AS TriggerName FROM RDB$DATABASE WHERE 1=0;
''',
    'sequence_metadata': r'''
SELECT CAST(NULL AS BIGINT) AS StartValue
     , CAST(NULL AS BIGINT) AS IncrementBy
     , CAST(NULL AS BIGINT) AS CurrentValue
  FROM RDB$GENERATORS g
 WHERE COALESCE(g.RDB$SYSTEM_FLAG, 0) = 0
   AND TRIM(g.RDB$GENERATOR_NAME) = @objectName;
''',
    'function_source': r'''
SELECT f.RDB$FUNCTION_SOURCE AS BodySql
  FROM RDB$FUNCTIONS f
 WHERE TRIM(f.RDB$FUNCTION_NAME) = @objectName
   AND f.RDB$PACKAGE_NAME IS NULL;
''',
    'function_defaults': r'''
SELECT fa.RDB$ARGUMENT_POSITION AS Ordinal
     , fa.RDB$DEFAULT_SOURCE AS DefaultValue
  FROM RDB$FUNCTION_ARGUMENTS fa
 WHERE TRIM(fa.RDB$FUNCTION_NAME) = @objectName
   AND fa.RDB$PACKAGE_NAME IS NULL;
''',
    'routine_metadata': r'''
SELECT '' AS SchemaName
     , TRIM(p.RDB$PROCEDURE_NAME) AS ObjectName
     , 'Procedure' AS RoutineType
     , '' AS BodySql
     , '' AS ReturnTypeSql
  FROM RDB$PROCEDURES p
 WHERE TRIM(p.RDB$PROCEDURE_NAME) = @objectName
UNION ALL
SELECT '' AS SchemaName
     , TRIM(f.RDB$FUNCTION_NAME) AS ObjectName
     , 'Function' AS RoutineType
     , '' AS BodySql
     , COALESCE(CAST(fr.RDB$FIELD_TYPE AS VARCHAR(20)), CAST(fa.RDB$FIELD_TYPE AS VARCHAR(20)), '') AS ReturnTypeSql
  FROM RDB$FUNCTIONS f
  LEFT JOIN RDB$FUNCTION_ARGUMENTS fa
    ON fa.RDB$FUNCTION_NAME = f.RDB$FUNCTION_NAME
   AND fa.RDB$ARGUMENT_POSITION = f.RDB$RETURN_ARGUMENT
  LEFT JOIN RDB$FIELDS fr
    ON fr.RDB$FIELD_NAME = fa.RDB$FIELD_SOURCE
 WHERE TRIM(f.RDB$FUNCTION_NAME) = @objectName;
''',
    'routine_parameters': r'''
SELECT '' AS SchemaName
     , TRIM(pp.RDB$PROCEDURE_NAME) AS ObjectName
     , CASE
         WHEN COALESCE(pp.RDB$PARAMETER_TYPE, 0) = 1 THEN 'OUT'
         ELSE 'IN'
       END AS ParameterMode
     , COALESCE(TRIM(pp.RDB$PARAMETER_NAME), 'return') AS ParameterName
     , '' AS DataType
     , pp.RDB$PARAMETER_NUMBER AS Ordinal
     , '' AS DefaultValue
     , CASE WHEN COALESCE(pp.RDB$NULL_FLAG, 0) = 0 THEN 'YES' ELSE 'NO' END AS IsNullable
     , CAST(NULL AS INTEGER) AS CharMaxLen
     , CAST(NULL AS INTEGER) AS NumPrecision
     , CAST(NULL AS INTEGER) AS NumScale
     , '0' AS IsVariadic
     , '0' AS IsOrderByClause
     , '0' AS IsFrameClause
  FROM RDB$PROCEDURE_PARAMETERS pp
WHERE TRIM(pp.RDB$PROCEDURE_NAME) = @objectName
UNION ALL
SELECT '' AS SchemaName
     , TRIM(fa.RDB$FUNCTION_NAME) AS ObjectName
     , CASE
         WHEN COALESCE(TRIM(fa.RDB$ARGUMENT_NAME), '') = '' THEN 'RETURN'
         WHEN fa.RDB$ARGUMENT_POSITION = COALESCE(f.RDB$RETURN_ARGUMENT, 0) THEN 'RETURN'
         ELSE 'IN'
       END AS ParameterMode
     , COALESCE(TRIM(fa.RDB$ARGUMENT_NAME), 'return') AS ParameterName
     , COALESCE(CAST(fr.RDB$FIELD_TYPE AS VARCHAR(20)), CAST(fa.RDB$FIELD_TYPE AS VARCHAR(20)), '') AS DataType
     , fa.RDB$ARGUMENT_POSITION AS Ordinal
     , '' AS DefaultValue
     , CASE WHEN COALESCE(fa.RDB$NULL_FLAG, 0) = 0 THEN 'YES' ELSE 'NO' END AS IsNullable
     , CAST(COALESCE(fr.RDB$CHARACTER_LENGTH, fa.RDB$CHARACTER_LENGTH) AS INTEGER) AS CharMaxLen
     , CAST(COALESCE(fr.RDB$FIELD_PRECISION, fa.RDB$FIELD_PRECISION) AS INTEGER) AS NumPrecision
     , CAST(ABS(COALESCE(fr.RDB$FIELD_SCALE, fa.RDB$FIELD_SCALE)) AS INTEGER) AS NumScale
     , '0' AS IsVariadic
     , '0' AS IsOrderByClause
     , '0' AS IsFrameClause
  FROM RDB$FUNCTION_ARGUMENTS fa
  JOIN RDB$FUNCTIONS f
    ON f.RDB$FUNCTION_NAME = fa.RDB$FUNCTION_NAME
  LEFT JOIN RDB$FIELDS fr
    ON fr.RDB$FIELD_NAME = fa.RDB$FIELD_SOURCE
 WHERE TRIM(f.RDB$FUNCTION_NAME) = @objectName
''',
}
