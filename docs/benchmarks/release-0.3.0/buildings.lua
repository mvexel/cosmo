local output = osm2pgsql.define_way_table('bench_buildings', {
    { column = 'name', type = 'text' },
    { column = 'geom', type = 'polygon', projection = 4326, not_null = true }
})
function osm2pgsql.process_way(object)
    if object.tags.building ~= nil and object.is_closed then
        output:insert({ name = object.tags.name, geom = object:as_polygon() })
    end
end
