INSERT INTO device_types (id, type_name) VALUES
    (1, 'Датчик температуры цеха'),
    (2, 'Уличный метеодатчик'),
    (3, 'Датчик склада'),
    (4, 'Датчик серверной'),
    (5, 'Датчик теплицы')
ON CONFLICT (id) DO UPDATE SET type_name = EXCLUDED.type_name;
