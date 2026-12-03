import { BadRequestException } from '@nestjs/common';
import { fechaGuayaquil } from './horometro-proyeccion';
import { ACEITE_ENTREGADO_SQL } from './oil-deliveries';

const DIA_MS = 86_400_000;

export type OilForecastRange = { desde: string; hasta: string };

export function resolveOilForecastRange(input: { desde?: string; hasta?: string }, now: Date): OilForecastRange {
  const today = fechaGuayaquil(now);
  const desde = input.desde ?? today;
  const hasta = input.hasta ?? fechaGuayaquil(new Date(now.getTime() + 30 * DIA_MS));
  const valid = /^\d{4}-\d{2}-\d{2}$/;
  for (const date of [desde, hasta]) {
    if (!valid.test(date) || !Number.isFinite(startOfDay(date)) || fechaGuayaquil(new Date(startOfDay(date))) !== date) {
      throw new BadRequestException('Ingrese fechas válidas con formato AAAA-MM-DD.');
    }
  }
  if (desde > hasta) throw new BadRequestException('La fecha inicial no puede ser posterior a la fecha final.');
  return { desde, hasta };
}

function startOfDay(date: string) {
  return Date.parse(date + 'T00:00:00-05:00');
}

type OilForecastEquipment = {
  equipo_id: string;
  equipo_codigo: string;
  equipo_nombre: string;
  marca: string | null;
  central_id: string | null;
  central: string;
  horometro_actual: number | string | null;
  horometro_ultimo_mantenimiento?: number | null;
  fecha_ultimo_mantenimiento?: string | null;
  ultima_ot?: string | null;
  ultimo_plan?: string | null;
  frecuencia: number | string | null;
  frecuencia_unidad: string | null;
  horometro_objetivo?: number | null;
  horas_restantes?: number | null;
  ritmo_horas_dia?: number | string | null;
  fecha_proximo_mantenimiento?: string | null;
  aplica: boolean;
  horometro_pendiente?: boolean;
  referencia_estimada?: boolean;
  motivo_referencia_estimada?: string | null;
  motivo_sin_proyeccion?: string | null;
  servicios_mpg?: { work_order_id: string; work_order_code: string; cerrada_en: string | null }[];
};

export type ForecastDelivery = {
  work_order_id: string;
  material: string;
  galones: string | number;
  costo: string | number | null;
};

export const OIL_FORECAST_DELIVERIES_SQL = `
  WITH entregas AS (
    ${ACEITE_ENTREGADO_SQL}
  )
  SELECT e.work_order_id, e.material_label AS material, SUM(e.galones) AS galones,
    CASE WHEN BOOL_AND(e.costo <> 0) AND SUM(e.costo) > 0 THEN SUM(e.costo) END AS costo
  FROM entregas e
  LEFT JOIN kpi_inventory.tb_bodega b ON b.id = e.bodega_id
  WHERE e.work_order_id = ANY($1::uuid[]) AND e.galones <> 0 AND NOT COALESCE(b.es_chatarra, false)
    AND NOT EXISTS (
      SELECT 1 FROM kpi_inventory.tb_transferencia_bodega t
      WHERE e.movimiento_id IN (t.movimiento_salida_id, t.movimiento_ingreso_id)
    )
    AND NOT EXISTS (
      SELECT 1 FROM kpi_inventory.tb_transferencia_bodega_det d
      WHERE e.kardex_id IN (d.kardex_salida_id, d.kardex_ingreso_id)
    )
  GROUP BY e.work_order_id, e.producto_id, e.material_label
  HAVING SUM(e.galones) > 0
  ORDER BY e.material_label
`;

function schedule(row: OilForecastEquipment, range: OilForecastRange, now: Date) {
  if (!row.aplica || row.horas_restantes == null || row.horometro_pendiente) {
    return { motivo: row.motivo_sin_proyeccion || 'Lectura del último mantenimiento pendiente' } as const;
  }
  const speed = Number(row.ritmo_horas_dia);
  const hours = row.horas_restantes;
  if (hours > 0 && !(speed > 0)) return { motivo: 'Sin ritmo de operación medido' } as const;

  const from = Math.max(startOfDay(range.desde), now.getTime());
  const until = startOfDay(range.hasta) + DIA_MS;
  const first = now.getTime() + (hours > 0 ? hours / speed * DIA_MS : 0);
  const interval = speed > 0 ? Number(row.frecuencia) / speed * DIA_MS : 0;
  if (from >= until || first >= until || !Number.isFinite(first)) return null;

  // Un cambio vencido se presupuesta una vez desde hoy. Los ciclos siguientes
  // conservan la frecuencia del equipo y el ritmo observado.
  const offset = interval > 0 ? Math.max(0, Math.ceil((from - first) / interval)) : 0;
  const start = first + offset * interval;
  if (start < from || start >= until) return null;
  const count = interval > 0 ? Math.ceil((until - start) / interval) : 1;

  return {
    cambios: count,
    fecha_aproximada: fechaGuayaquil(new Date(start)),
    ultimo_cambio_en_rango: fechaGuayaquil(new Date(start + (count - 1) * interval)),
    horometro_objetivo_rango: (hours < 0 && offset > 0
      ? Number(row.horometro_actual)
      : Number(row.horometro_objetivo)) + offset * Number(row.frecuencia),
    estado: hours < 0 && offset === 0 ? 'VENCIDO' : 'PROYECTADO',
  } as const;
}

export function buildOilForecast(
  equipment: OilForecastEquipment[],
  deliveries: ForecastDelivery[],
  range: OilForecastRange,
  now: Date,
) {
  const byOrder = new Map<string, ForecastDelivery[]>();
  for (const delivery of deliveries) {
    const materials = byOrder.get(delivery.work_order_id) ?? [];
    materials.push(delivery);
    byOrder.set(delivery.work_order_id, materials);
  }
  const sumGallons = (materials: ForecastDelivery[] | undefined) =>
    materials?.reduce((sum, line) => sum + Number(line.galones), 0) ?? null;

  const equipos = equipment.map(({ equipo_id, equipo_codigo, equipo_nombre, central_id, central }) =>
    ({ equipo_id, equipo_codigo, equipo_nombre, central_id, central }),
  );
  const filas = equipment.flatMap(row => {
    const planned = schedule(row, range, now);
    if (!planned) return [];
    const services = row.servicios_mpg;
    const latest = services?.[0];
    const reference = services?.find(ot => byOrder.has(ot.work_order_id));
    const materials = reference ? byOrder.get(reference.work_order_id) ?? [] : [];
    const changes = 'cambios' in planned ? planned.cambios : null;
    const gallons = sumGallons(materials.length ? materials : undefined);
    const lines = materials.map(item => ({
      material: item.material,
      galones_por_cambio: Number(item.galones),
      galones_estimados: changes ? Number(item.galones) * changes : null,
      costo_por_cambio: item.costo == null ? null : Number(item.costo),
      costo_estimado: item.costo == null || !changes ? null : Number(item.costo) * changes,
    }));
    return [{
      equipo_id: row.equipo_id,
      equipo_codigo: row.equipo_codigo,
      equipo_nombre: row.equipo_nombre,
      central_id: row.central_id,
      central: row.central,
      marca: row.marca,
      horometro_actual: row.horometro_actual,
      horometro_base: row.horometro_ultimo_mantenimiento ?? null,
      fecha_ultimo_mantenimiento: latest?.cerrada_en?.slice(0, 10) ?? null,
      ultima_ot: latest?.work_order_code ?? null,
      frecuencia: row.frecuencia,
      frecuencia_unidad: row.frecuencia_unidad,
      horas_restantes: row.horas_restantes ?? null,
      fecha_objetivo: row.fecha_proximo_mantenimiento ?? null,
      motivo_referencia_estimada: row.motivo_referencia_estimada ?? null,
      ...planned,
      galones_ultimo_mantenimiento: sumGallons(latest && byOrder.get(latest.work_order_id)),
      galones_por_cambio: gallons,
      galones_estimados: gallons == null || !changes ? null : gallons * changes,
      costo_estimado: lines.length && lines.every(line => line.costo_estimado != null)
        ? lines.reduce((total, line) => total + (line.costo_estimado ?? 0), 0)
        : null,
      ot_aceite: reference?.work_order_code ?? null,
      fecha_referencia_aceite: reference?.cerrada_en?.slice(0, 10) ?? null,
      aceites: lines,
    }];
  });
  return { ...range, fecha_calculo: fechaGuayaquil(now), equipos, filas };
}
