local output = osm2pgsql.define_node_table('bench_trees', {
    { column = 'name', type = 'text' },
    { column = 'geom', type = 'point', projection = 4326, not_null = true }
})
function osm2pgsql.process_node(object)
    if object.tags.natural == "tree" then
        output:insert({ name = object.tags.name, geom = object:as_point() })
    end
end
