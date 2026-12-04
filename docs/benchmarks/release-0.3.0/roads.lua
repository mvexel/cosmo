local output = osm2pgsql.define_way_table('bench_roads', {
    { column = 'name', type = 'text' },
    { column = 'geom', type = 'linestring', projection = 4326, not_null = true }
})
function osm2pgsql.process_way(object)
    if object.tags.highway ~= nil and object.tags.area ~= "yes" then
        output:insert({ name = object.tags.name, geom = object:as_linestring() })
    end
end
