BEGIN;
SET LOCAL lock_timeout = '10s';

ALTER TABLE kpi_inventory.tb_entrega_material_det
  ADD COLUMN IF NOT EXISTS reserva_stock_id uuid
  REFERENCES kpi_inventory.tb_reserva_stock (id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_entrega_material_det_reserva_stock
  ON kpi_inventory.tb_entrega_material_det (reserva_stock_id)
  WHERE reserva_stock_id IS NOT NULL;

COMMIT;

-- Verificación de trazabilidad para entregas posteriores al despliegue.
-- SELECT d.reserva_stock_id, e.work_order_id, d.producto_id, d.bodega_id, d.cantidad
-- FROM kpi_inventory.tb_entrega_material_det d
-- JOIN kpi_inventory.tb_entrega_material e ON e.id = d.entrega_id
-- WHERE d.reserva_stock_id IS NOT NULL AND NOT d.is_deleted AND NOT e.is_deleted
-- ORDER BY d.created_at DESC LIMIT 20;
