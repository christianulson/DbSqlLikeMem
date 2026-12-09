"""Catalog SQL for postgresql, ported from SqlMetadataQueryFactory.cs."""

QUERIES = {
    'list_objects': r'''
SELECT n.nspname AS SchemaName, c.relname AS ObjectName,
       CASE c.relkind WHEN 'r' THEN 'Table' WHEN 'v' THEN 'View' ELSE c.relkind::text END AS ObjectType
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r','v') AND n.nspname NOT IN ('pg_catalog', 'information_schema')

UNION ALL
SELECT routine_schema AS SchemaName, routine_name AS ObjectName,
       CASE routine_type WHEN 'FUNCTION' THEN 'Function' ELSE 'Procedure' END AS ObjectType
FROM information_schema.routines
WHERE routine_schema NOT IN ('pg_catalog', 'information_schema')

UNION ALL
SELECT sequence_schema AS SchemaName, sequence_name AS ObjectName, 'Sequence' AS ObjectType
FROM information_schema.sequences
WHERE sequence_schema NOT IN ('pg_catalog', 'information_schema')

ORDER BY SchemaName, ObjectType, ObjectName;
''',
    'object_columns': r'''
SELECT column_name AS ColumnName, data_type AS DataType, ordinal_position AS Ordinal,
       is_nullable AS IsNullable,
       CASE WHEN column_default LIKE 'nextval(%' THEN 'identity' ELSE '' END AS Extra,
       column_default AS DefaultValue,
       character_maximum_length AS CharMaxLen,
       numeric_precision AS NumPrecision,
       numeric_scale AS NumScale,
       udt_name AS ColumnType,
       '' AS ColumnGenerated
FROM information_schema.columns
WHERE table_schema = @schemaName AND table_name = @objectName
ORDER BY ordinal_position;
''',
    'primary_key': r'''
SELECT a.attname AS ColumnName
FROM pg_constraint con
JOIN pg_class rel ON rel.oid = con.conrelid
JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
JOIN unnest(con.conkey) WITH ORDINALITY AS cols(attnum, ord) ON true
JOIN pg_attribute a ON a.attrelid = rel.oid AND a.attnum = cols.attnum
WHERE con.contype='p' AND nsp.nspname=@schemaName AND rel.relname=@objectName
ORDER BY cols.ord;
''',
    'indexes': r'''
SELECT i.relname AS IndexName, ix.indisunique AS IsUnique, a.attname AS ColumnName, ord.n AS Seq
FROM pg_class t
JOIN pg_namespace n ON n.oid=t.relnamespace
JOIN pg_index ix ON ix.indrelid=t.oid
JOIN pg_class i ON i.oid=ix.indexrelid
JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS ord(attnum,n) ON true
JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=ord.attnum
WHERE n.nspname=@schemaName AND t.relname=@objectName
ORDER BY i.relname, ord.n;
''',
    'foreign_keys': r'''
SELECT a.attname AS ColumnName, rel_ref.relname AS RefTable, a_ref.attname AS RefColumn
     , con.conname AS ConstraintName, keys.ord AS Seq
     , (SELECT nspname FROM pg_namespace WHERE oid=rel_ref.relnamespace) AS RefSchema
FROM pg_constraint con
JOIN pg_class rel ON rel.oid=con.conrelid
JOIN pg_namespace nsp ON nsp.oid=rel.relnamespace
JOIN pg_class rel_ref ON rel_ref.oid=con.confrelid
JOIN unnest(con.conkey, con.confkey) WITH ORDINALITY AS keys(attnum, refattnum, ord) ON true
JOIN pg_attribute a ON a.attrelid=rel.oid AND a.attnum=keys.attnum
JOIN pg_attribute a_ref ON a_ref.attrelid=rel_ref.oid AND a_ref.attnum=keys.refattnum
WHERE con.contype='f' AND nsp.nspname=@schemaName AND rel.relname=@objectName
ORDER BY keys.ord;
''',
    'triggers': r'''
SELECT t.tgname AS TriggerName
FROM pg_trigger t
JOIN pg_class c ON c.oid=t.tgrelid
JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE NOT t.tgisinternal AND n.nspname=@schemaName AND c.relname=@objectName
ORDER BY t.tgname;
''',
    'sequence_metadata': r'''
SELECT start_value::bigint AS StartValue
     , increment_by::bigint AS IncrementBy
     , last_value::bigint AS CurrentValue
  FROM pg_sequences
 WHERE schemaname=@schemaName
   AND sequencename=@objectName;
''',
    'routine_metadata': r'''
SELECT routine_schema AS SchemaName
     , routine_name AS ObjectName
     , routine_type AS RoutineType
     , data_type AS ReturnTypeSql
     , routine_definition AS BodySql
  FROM information_schema.routines
 WHERE routine_schema = @schemaName
   AND routine_name = @objectName;
''',
    'routine_parameters': r'''
SELECT r.routine_schema AS SchemaName
     , r.routine_name AS ObjectName
     , CASE
         WHEN ordinal_position = 0 THEN 'RETURN'
         ELSE COALESCE(parameter_mode, 'IN')
       END AS ParameterMode
     , COALESCE(p.parameter_name, 'return') AS ParameterName
     , p.parameter_name IS NULL AS UnnamedParameter
     , p.data_type AS DataType
     , p.ordinal_position AS Ordinal
     , COALESCE(p.parameter_default, '') AS DefaultValue
     , CASE WHEN p.ordinal_position = 0 THEN 'NO' ELSE 'YES' END AS IsNullable
     , p.character_maximum_length AS CharMaxLen
     , p.numeric_precision AS NumPrecision
     , p.numeric_scale AS NumScale
     , CASE WHEN COALESCE(p.parameter_mode, '') LIKE '%VARIADIC%' THEN '1' ELSE '0' END AS IsVariadic
     , '0' AS IsOrderByClause
     , '0' AS IsFrameClause
  FROM information_schema.routines r
  JOIN information_schema.parameters p
    ON p.specific_schema = r.specific_schema
   AND p.specific_name = r.specific_name
 WHERE r.routine_schema = @schemaName
   AND r.routine_name = @objectName
 ORDER BY p.ordinal_position;
''',
}
