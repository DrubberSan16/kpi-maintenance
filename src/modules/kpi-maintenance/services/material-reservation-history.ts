// Las entregas nuevas identifican la reserva que descontaron. Las antiguas
// solo se pueden atribuir cuando las fechas identifican una reserva concreta.
export const MATERIAL_RESERVATION_HISTORY_SQL = `
  WITH reservas AS (
    SELECT r.id, r.work_order_id, r.producto_id, r.bodega_id, r.cantidad,
           r.estado, r.condicion_material, r.created_at, r.updated_at
    FROM kpi_inventory.tb_reserva_stock r
    WHERE r.producto_id = $1 AND r.bodega_id = $2 AND NOT r.is_deleted
  ),
  candidatos AS (
    SELECT r.id AS reserva_id, d.id AS detalle_id, d.cantidad,
           e.is_deleted OR d.is_deleted OR COALESCE(m.is_deleted OR m.estado = 'ANULADO', false) AS anulado,
           RANK() OVER (
             PARTITION BY d.id ORDER BY CASE WHEN d.created_at = r.updated_at THEN 0 ELSE 1 END
           ) AS prioridad
    FROM reservas r
    JOIN kpi_inventory.tb_entrega_material e ON e.work_order_id = r.work_order_id
    JOIN kpi_inventory.tb_entrega_material_det d
      ON d.entrega_id = e.id AND d.producto_id = r.producto_id AND d.bodega_id = r.bodega_id
    LEFT JOIN kpi_inventory.tb_kardex k ON k.id = d.kardex_id
    LEFT JOIN kpi_inventory.tb_movimiento_inventario m ON m.id = k.movimiento_id
    WHERE d.cantidad > 0
      AND (d.reserva_stock_id = r.id OR (
        d.reserva_stock_id IS NULL AND d.created_at >= r.created_at
        AND (r.estado = 'RESERVADO' OR d.created_at <= r.updated_at)
      ))
  ),
  coincidencias AS (
    SELECT *, COUNT(*) OVER (PARTITION BY detalle_id) AS reservas_encontradas
    FROM candidatos WHERE prioridad = 1
  ),
  consumos AS (
    SELECT reserva_id,
           SUM(cantidad) FILTER (WHERE reservas_encontradas = 1 AND NOT anulado) AS cantidad_consumida,
           BOOL_OR(reservas_encontradas > 1 AND NOT anulado) AS consumo_ambiguo,
           BOOL_OR(reservas_encontradas = 1 AND anulado) AS consumo_anulado
    FROM coincidencias GROUP BY reserva_id
  )
  SELECT r.*, c.cantidad_consumida, c.consumo_ambiguo, c.consumo_anulado
  FROM reservas r LEFT JOIN consumos c ON c.reserva_id = r.id
  ORDER BY r.created_at DESC, r.id DESC
`;
