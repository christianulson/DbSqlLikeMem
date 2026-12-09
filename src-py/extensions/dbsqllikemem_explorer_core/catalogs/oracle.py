"""Catalog SQL for oracle, ported from SqlMetadataQueryFactory.cs."""

QUERIES = {
    'list_objects': r'''
SELECT OWNER AS SchemaName
     , OBJECT_NAME AS ObjectName
     , CASE OBJECT_TYPE
       WHEN 'TABLE' THEN 'Table'
       WHEN 'VIEW' THEN 'View'
       WHEN 'PROCEDURE' THEN 'Procedure'
       WHEN 'FUNCTION' THEN 'Function'
       WHEN 'SEQUENCE' THEN 'Sequence'
       ELSE OBJECT_TYPE
       END AS ObjectType
FROM ALL_OBJECTS
WHERE OBJECT_TYPE IN ('TABLE', 'VIEW', 'PROCEDURE', 'FUNCTION', 'SEQUENCE')

ORDER BY OWNER, ObjectType, OBJECT_NAME
''',
    'object_columns': r'''
SELECT COLUMN_NAME AS ColumnName, DATA_TYPE AS DataType, COLUMN_ID AS Ordinal,
       NULLABLE AS IsNullable,
       '' AS Extra,
       DATA_DEFAULT AS DefaultValue,
       CHAR_LENGTH AS CharMaxLen,
       DATA_PRECISION AS NumPrecision,
       DATA_SCALE AS NumScale,
       DATA_TYPE AS ColumnType,
       '' AS ColumnGenerated
FROM ALL_TAB_COLUMNS
WHERE OWNER = :schemaName AND TABLE_NAME = :objectName
ORDER BY COLUMN_ID
''',
    'primary_key': r'''
SELECT cols.COLUMN_NAME AS ColumnName
FROM ALL_CONSTRAINTS cons
JOIN ALL_CONS_COLUMNS cols ON cols.OWNER = cons.OWNER AND cols.CONSTRAINT_NAME = cons.CONSTRAINT_NAME
WHERE cons.CONSTRAINT_TYPE='P' AND cons.OWNER=:schemaName AND cons.TABLE_NAME=:objectName
ORDER BY cols.POSITION
''',
    'indexes': r'''
SELECT i.INDEX_NAME AS IndexName, i.UNIQUENESS AS Uniqueness, c.COLUMN_NAME AS ColumnName, c.COLUMN_POSITION AS Seq
FROM ALL_INDEXES i
JOIN ALL_IND_COLUMNS c ON c.INDEX_OWNER=i.OWNER AND c.INDEX_NAME=i.INDEX_NAME
WHERE i.TABLE_OWNER=:schemaName AND i.TABLE_NAME=:objectName
ORDER BY i.INDEX_NAME, c.COLUMN_POSITION
''',
    'foreign_keys': r'''
SELECT cc.COLUMN_NAME AS ColumnName, rcc.TABLE_NAME AS RefTable, rcc.COLUMN_NAME AS RefColumn
     , c.CONSTRAINT_NAME AS ConstraintName, cc.POSITION AS Seq, rcc.OWNER AS RefSchema
FROM ALL_CONSTRAINTS c
JOIN ALL_CONS_COLUMNS cc ON cc.OWNER=c.OWNER AND cc.CONSTRAINT_NAME=c.CONSTRAINT_NAME
JOIN ALL_CONSTRAINTS rc ON rc.OWNER=c.R_OWNER AND rc.CONSTRAINT_NAME=c.R_CONSTRAINT_NAME
JOIN ALL_CONS_COLUMNS rcc ON rcc.OWNER=rc.OWNER AND rcc.CONSTRAINT_NAME=rc.CONSTRAINT_NAME AND rcc.POSITION=cc.POSITION
WHERE c.CONSTRAINT_TYPE='R' AND c.OWNER=:schemaName AND c.TABLE_NAME=:objectName
ORDER BY cc.POSITION
''',
    'triggers': r'''
SELECT TRIGGER_NAME AS TriggerName
FROM ALL_TRIGGERS
WHERE OWNER=:schemaName AND TABLE_NAME=:objectName
ORDER BY TRIGGER_NAME
''',
    'sequence_metadata': r'''
SELECT LAST_NUMBER AS StartValue
     , INCREMENT_BY AS IncrementBy
     , LAST_NUMBER AS CurrentValue
FROM ALL_SEQUENCES
WHERE SEQUENCE_OWNER=:schemaName AND SEQUENCE_NAME=:objectName
''',
    'routine_metadata': r'''
SELECT p.OWNER AS SchemaName
     , p.OBJECT_NAME AS ObjectName
     , CASE p.OBJECT_TYPE WHEN 'FUNCTION' THEN 'Function' ELSE 'Procedure' END AS RoutineType
     , COALESCE((SELECT MAX(a.DATA_TYPE)
                   FROM ALL_ARGUMENTS a
                  WHERE a.OWNER = p.OWNER
                    AND a.OBJECT_NAME = p.OBJECT_NAME
                    AND a.OBJECT_ID = p.OBJECT_ID
                    AND a.POSITION = 0
                    AND a.DATA_LEVEL = 0), '') AS ReturnTypeSql
     , (SELECT LISTAGG(TRIM(s.TEXT), CHR(10)) WITHIN GROUP (ORDER BY s.LINE)
          FROM ALL_SOURCE s
         WHERE s.OWNER = p.OWNER
           AND s.NAME = p.OBJECT_NAME
           AND s.TYPE = CASE p.OBJECT_TYPE WHEN 'FUNCTION' THEN 'FUNCTION' ELSE 'PROCEDURE' END) AS BodySql
  FROM ALL_PROCEDURES p
 WHERE p.OWNER = :schemaName
   AND p.OBJECT_NAME = :objectName;
''',
    'routine_parameters': r'''
SELECT a.OWNER AS SchemaName
     , a.OBJECT_NAME AS ObjectName
     , CASE
         WHEN a.POSITION = 0 THEN 'RETURN'
         WHEN a.IN_OUT = 'OUT' THEN 'OUT'
         ELSE 'IN'
       END AS ParameterMode
     , COALESCE(a.ARGUMENT_NAME, 'return') AS ParameterName
     , COALESCE(a.DATA_TYPE, '') AS DataType
     , a.POSITION AS Ordinal
     , CASE WHEN a.DEFAULTED = 'Y' THEN 'Y' ELSE '' END AS DefaultValue
     , CASE WHEN a.IN_OUT = 'OUT' THEN 'NO' ELSE 'YES' END AS IsNullable
     , a.CHAR_LENGTH AS CharMaxLen
     , a.DATA_PRECISION AS NumPrecision
     , a.DATA_SCALE AS NumScale
     , CASE WHEN a.IN_OUT = 'IN/OUT' THEN '1' ELSE '0' END AS IsVariadic
     , '0' AS IsOrderByClause
     , '0' AS IsFrameClause
  FROM ALL_ARGUMENTS a
 WHERE a.OWNER = :schemaName
   AND a.OBJECT_NAME = :objectName
 ORDER BY a.POSITION;
''',
}
