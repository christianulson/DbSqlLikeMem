"""Catalog SQL for sqlserver, ported from SqlMetadataQueryFactory.cs."""

QUERIES = {
    'list_objects': r'''
SELECT s.name AS [SchemaName]
       , o.name AS [ObjectName]
       , CASE o.type
         WHEN 'U' THEN 'Table'
         WHEN 'V' THEN 'View'
         WHEN 'P' THEN 'Procedure'
         WHEN 'SO' THEN 'Sequence'
         WHEN 'FN' THEN 'Function'
         WHEN 'IF' THEN 'Function'
         WHEN 'TF' THEN 'Function'
         WHEN 'FS' THEN 'Function'
         WHEN 'FT' THEN 'Function'
         ELSE o.type
         END AS [ObjectType]
    FROM sys.objects o
    JOIN sys.schemas s ON s.schema_id = o.schema_id
   WHERE o.type IN ('U', 'V', 'P', 'SO', 'FN', 'IF', 'TF', 'FS', 'FT')
ORDER BY s.name
       , ObjectType
       , o.name;
''',
    'object_columns': r'''
SELECT c.name AS [ColumnName]
       , t.name AS [DataType]
       , c.column_id AS [Ordinal]
       , c.is_nullable AS [IsNullable]
       , c.is_identity AS [IsIdentity]
       , OBJECT_DEFINITION(c.default_object_id) AS [DefaultValue]
       , CASE WHEN t.name IN ('nchar', 'nvarchar', 'sysname') AND c.max_length > 0 THEN c.max_length / 2 ELSE c.max_length END AS [CharMaxLen]
       , c.precision AS [NumPrecision]
       , c.scale AS [NumScale]
       , '' AS [ColumnType]
       , '' AS [ColumnGenerated]
    FROM sys.columns c
    JOIN sys.types t ON t.user_type_id = c.user_type_id
    JOIN sys.objects o ON o.object_id = c.object_id
    JOIN sys.schemas s ON s.schema_id = o.schema_id
   WHERE s.name = @schemaName AND o.name = @objectName
ORDER BY c.column_id;
''',
    'primary_key': r'''
SELECT c.name AS [ColumnName]
  FROM sys.indexes i
  JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
  JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
  JOIN sys.objects o ON o.object_id = i.object_id
  JOIN sys.schemas s ON s.schema_id = o.schema_id
 WHERE i.is_primary_key = 1
   AND s.name=@schemaName
   AND o.name=@objectName
 ORDER BY ic.key_ordinal;
''',
    'indexes': r'''
SELECT i.name AS [IndexName]
       , i.is_unique AS [IsUnique]
       , c.name AS [ColumnName]
       , ic.key_ordinal AS [Seq]
    FROM sys.indexes i
    JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id
    JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
    JOIN sys.objects o ON o.object_id=i.object_id
    JOIN sys.schemas s ON s.schema_id=o.schema_id
   WHERE i.is_hypothetical=0
     AND ic.key_ordinal > 0
     AND i.name IS NOT NULL
     AND s.name=@schemaName
     AND o.name=@objectName
ORDER BY i.name, ic.key_ordinal;
''',
    'foreign_keys': r'''
SELECT pc.name AS [ColumnName]
       , fkc.constraint_object_id AS [ConstraintName]
       , fkc.constraint_column_id AS [Seq]
       , SCHEMA_NAME(rt.schema_id) AS [RefSchema]
       , rt.name AS [RefTable]
       , rc.name AS [RefColumn]
    FROM sys.foreign_key_columns fkc
    JOIN sys.objects o ON o.object_id=fkc.parent_object_id
    JOIN sys.schemas s ON s.schema_id=o.schema_id
    JOIN sys.columns pc ON pc.object_id=fkc.parent_object_id AND pc.column_id=fkc.parent_column_id
    JOIN sys.objects rt ON rt.object_id=fkc.referenced_object_id
    JOIN sys.columns rc ON rc.object_id=fkc.referenced_object_id
                       AND rc.column_id=fkc.referenced_column_id
   WHERE s.name=@schemaName AND o.name=@objectName
ORDER BY fkc.constraint_column_id;
''',
    'triggers': r'''
SELECT tr.name AS [TriggerName]
    FROM sys.triggers tr
    JOIN sys.objects o ON o.object_id=tr.parent_id
    JOIN sys.schemas s ON s.schema_id=o.schema_id
   WHERE s.name=@schemaName AND o.name=@objectName
ORDER BY tr.name;
''',
    'sequence_metadata': r'''
SELECT CAST(seq.start_value AS bigint) AS [StartValue]
     , CAST(seq.increment AS bigint) AS [IncrementBy]
     , CAST(seq.current_value AS bigint) AS [CurrentValue]
  FROM sys.sequences seq
  JOIN sys.schemas s ON s.schema_id=seq.schema_id
 WHERE s.name=@schemaName
   AND seq.name=@objectName;
''',
    'routine_metadata': r'''
SELECT s.name AS [SchemaName]
     , o.name AS [ObjectName]
     , CASE WHEN o.type IN ('FN', 'IF', 'TF', 'FS', 'FT') THEN 'Function' ELSE 'Procedure' END AS [RoutineType]
     , COALESCE(t.name, '') AS [ReturnTypeSql]
     , COALESCE(m.definition, OBJECT_DEFINITION(o.object_id), '') AS [BodySql]
  FROM sys.objects o
  JOIN sys.schemas s ON s.schema_id = o.schema_id
  LEFT JOIN sys.sql_modules m ON m.object_id = o.object_id
  LEFT JOIN sys.parameters p0 ON p0.object_id = o.object_id AND p0.parameter_id = 0
  LEFT JOIN sys.types t ON t.user_type_id = p0.user_type_id
 WHERE s.name = @schemaName
   AND o.name = @objectName
   AND o.type IN ('P', 'FN', 'IF', 'TF', 'FS', 'FT');
''',
    'routine_parameters': r'''
SELECT s.name AS [SchemaName]
     , o.name AS [ObjectName]
     , CASE
         WHEN p.parameter_id = 0 THEN 'RETURN'
         WHEN p.is_output = 1 THEN 'OUT'
         ELSE 'IN'
       END AS [ParameterMode]
     , CASE WHEN p.parameter_id = 0 THEN 'return' ELSE REPLACE(REPLACE(p.name, '@', ''), ' ', '') END AS [ParameterName]
     , COALESCE(t.name, '') AS [DataType]
     , p.parameter_id AS [Ordinal]
     , CASE WHEN p.has_default_value = 1 THEN COALESCE(CONVERT(nvarchar(4000), p.default_value), '') ELSE '' END AS [DefaultValue]
     , CASE WHEN p.is_nullable = 1 THEN 'YES' ELSE 'NO' END AS [IsNullable]
     , CASE WHEN t.name IN ('nchar', 'nvarchar', 'sysname') AND p.max_length > 0 THEN p.max_length / 2 ELSE p.max_length END AS [CharMaxLen]
     , p.precision AS [NumPrecision]
     , p.scale AS [NumScale]
     , '0' AS [IsVariadic]
     , '0' AS [IsOrderByClause]
     , '0' AS [IsFrameClause]
  FROM sys.parameters p
  JOIN sys.objects o ON o.object_id = p.object_id
  JOIN sys.schemas s ON s.schema_id = o.schema_id
  LEFT JOIN sys.types t ON t.user_type_id = p.user_type_id
 WHERE s.name = @schemaName
   AND o.name = @objectName
   AND o.type IN ('P', 'FN', 'IF', 'TF', 'FS', 'FT')
 ORDER BY p.parameter_id;
''',
}
