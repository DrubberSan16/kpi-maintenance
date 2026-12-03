import { buildOilForecast, resolveOilForecastRange } from './oil-change-forecast';

const now = new Date('2026-12-01T05:00:00Z');
const range = { desde: '2026-12-01', hasta: '2026-12-31' };
const currentService = {
  work_order_id: 'current',
  work_order_code: 'OT-200',
  cerrada_en: '2026-11-01T18:00:00',
};
const priorService = {
  work_order_id: 'prior',
  work_order_code: 'OT-100',
  cerrada_en: '2026-10-12T18:00:00',
};
const equipment = {
  equipo_id: 'ug1',
  equipo_codigo: 'UG01',
  equipo_nombre: 'Generador 1',
  central_id: 'tpta',
  central: 'TIPUTINI',
  marca: 'MTU',
  horometro_actual: 500,
  frecuencia: '100',
  frecuencia_unidad: 'HORAS',
  horometro_objetivo: 600,
  horas_restantes: 100,
  ritmo_horas_dia: '20',
  aplica: true,
  servicios_mpg: [currentService, priorService],
};

describe('Proyección de aceite', () => {
  it('repite los cambios según el ritmo y suma por separado galones y costo', () => {
    const delivery = { work_order_id: 'current', material: 'ACEITE A', galones: '65', costo: '325' };
    const result = buildOilForecast([equipment], [delivery], range, now);

    expect(result.fecha_calculo).toBe('2026-12-01');
    expect(result.filas[0]).toMatchObject({
      cambios: 6, fecha_aproximada: '2026-12-06', ultimo_cambio_en_rango: '2026-12-31',
      galones_ultimo_mantenimiento: 65, galones_estimados: 390, costo_estimado: 1950,
      aceites: [{ material: 'ACEITE A', galones_por_cambio: 65, galones_estimados: 390, costo_estimado: 1950 }],
    });
  });

  it('filtra un rango posterior sin incluir cambios previos y usa el historial si el último MPG no tiene entrega', () => {
    const delivery = { work_order_id: 'prior', material: 'ACEITE A', galones: '45', costo: null };
    const result = buildOilForecast([equipment], [delivery], { desde: '2026-12-10', hasta: '2026-12-20' }, now);

    expect(result.filas[0]).toMatchObject({
      cambios: 2, fecha_aproximada: '2026-12-11', ultimo_cambio_en_rango: '2026-12-16',
      ultima_ot: 'OT-200', ot_aceite: 'OT-100',
      galones_ultimo_mantenimiento: null, galones_estimados: 90, costo_estimado: null,
    });
  });

  it('separa los cambios vencidos de los equipos pendientes de lectura o ritmo', () => {
    const overdue = { ...equipment, horometro_actual: 623, horas_restantes: -23, ritmo_horas_dia: null };
    const pending = { ...equipment, equipo_id: 'ug2', horas_restantes: null, horometro_pendiente: true };
    const stopped = { ...equipment, equipo_id: 'ug3', ritmo_horas_dia: '0' };
    const result = buildOilForecast([overdue, pending, stopped], [], range, now);

    expect(result.filas).toMatchObject([
      { cambios: 1, estado: 'VENCIDO', fecha_aproximada: '2026-12-01', galones_estimados: null, costo_estimado: null },
      { equipo_id: 'ug2', motivo: 'Lectura del último mantenimiento pendiente' },
      { equipo_id: 'ug3', motivo: 'Sin ritmo de operación medido' },
    ]);
    expect(buildOilForecast([overdue], [], { desde: '2026-12-02', hasta: range.hasta }, now).filas).toEqual([]);
  });

  it('reinicia los objetivos posteriores al vencimiento desde la lectura actual', () => {
    const overdue = { ...equipment, horometro_actual: 623, horas_restantes: -23 };
    const result = buildOilForecast([overdue], [], { desde: '2026-12-02', hasta: range.hasta }, now);
    expect(result.filas[0]).toMatchObject({ estado: 'PROYECTADO', fecha_aproximada: '2026-12-06', horometro_objetivo_rango: 723 });
  });

  it('rechaza fechas imposibles y rangos invertidos', () => {
    expect(() => resolveOilForecastRange({ desde: '2026-02-30' }, now)).toThrow('fechas válidas');
    expect(() => resolveOilForecastRange({ desde: '2026-12-31', hasta: '2026-12-01' }, now)).toThrow('fecha inicial');
  });
});
