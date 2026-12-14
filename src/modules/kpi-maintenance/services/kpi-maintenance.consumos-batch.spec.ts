import {
  BadRequestException,
  ConflictException,
  ForbiddenException,
  HttpException,
} from '@nestjs/common';
import { KpiMaintenanceService } from './kpi-maintenance.service';

/**
 * Reservar varios materiales de una vez en una OT existente.
 *
 * La pantalla solo dejaba reservar un material por guardado. La reserva en
 * lote tiene que ser todo o nada: si un material de la lista no se puede
 * reservar, no queda reservado ninguno, y el mensaje dice cuál de la lista fue.
 */
type ServiceUnderTest = Record<string, any>;

const items = [
  { producto_id: 'prod-1', bodega_id: 'bod-1', cantidad: 2 },
  { producto_id: 'prod-2', bodega_id: 'bod-1', cantidad: 1.5, observacion: 'Urgente' },
  { producto_id: 'prod-3', bodega_id: 'bod-2', cantidad: 4 },
];

function createService(overrides: Record<string, any> = {}): ServiceUnderTest {
  const manager = { save: jest.fn(async (_entity: unknown, value: unknown) => value) };
  const workOrder = { id: 'wo-1', code: 'OT-1', status_workflow: 'PLANNED' };
  const service = Object.create(
    KpiMaintenanceService.prototype,
  ) as ServiceUnderTest;
  Object.assign(service, {
    manager,
    workOrder,
    woRepo: {},
    consumptionEditorIds: new Set(['editor-1']),
    dataSource: { transaction: jest.fn(async (work: any) => work(manager)) },
    findOneOrFail: jest.fn().mockResolvedValue(workOrder),
    assertWorkOrderAllowsMaterialReservation: jest.fn(),
    assertOperatorAssignedToWorkOrder: jest.fn().mockResolvedValue(undefined),
    assertCanEditWorkOrderConsumos: jest.fn().mockResolvedValue(undefined),
    lockWorkOrderForConsumos: jest.fn().mockResolvedValue(workOrder),
    hasWorkOrderMaterialIssue: jest.fn().mockResolvedValue(false),
    assertWarehouseVisibleForSucursal: jest.fn().mockResolvedValue(undefined),
    assertWorkOrderNotBlockedByActiveAnnex: jest.fn().mockResolvedValue(undefined),
    createConsumoWithManager: jest.fn(async (_manager: unknown, _wo: unknown, item: any) => ({
      saved: { id: `consumo-${item.producto_id}`, costo_unitario: '10.5' },
      producto: { id: item.producto_id },
      bodega: { id: item.bodega_id },
      subtotal: item.cantidad * 10.5,
    })),
    applyWorkOrderAuditStamp: jest.fn(),
    appendWorkOrderHistory: jest.fn().mockResolvedValue(undefined),
    resolveActorHistoryUserId: jest.fn().mockReturnValue('user-1'),
    writeSecurityLog: jest.fn().mockResolvedValue(undefined),
    queueWorkOrderConsumoEmail: jest.fn(),
    queueInventoryReservationEmail: jest.fn(),
    mapConsumoWithCatalogs: jest.fn((saved: any) => ({ id: saved.id })),
    ...overrides,
  });
  return service;
}

describe('KpiMaintenanceService reserva de varios materiales', () => {
  it('reserva todos en una sola transacción y avisa una sola vez', async () => {
    const service = createService();

    const result = await service.createConsumosBatch(
      'wo-1',
      { items },
      { username: 'bodega' },
    );

    expect(service.dataSource.transaction).toHaveBeenCalledTimes(1);
    expect(service.createConsumoWithManager).toHaveBeenCalledTimes(3);
    for (const [index, item] of items.entries()) {
      expect(service.createConsumoWithManager).toHaveBeenNthCalledWith(
        index + 1,
        service.manager,
        service.workOrder,
        item,
      );
    }
    expect(service.appendWorkOrderHistory).toHaveBeenCalledTimes(3);
    expect(service.queueWorkOrderConsumoEmail).toHaveBeenCalledTimes(1);
    const [, emailItems] = service.queueWorkOrderConsumoEmail.mock.calls[0];
    expect(emailItems).toEqual([
      expect.objectContaining({ producto_id: 'prod-1', costo_unitario: 10.5, subtotal: 21 }),
      expect.objectContaining({ producto_id: 'prod-2', observacion: 'Urgente', subtotal: 15.75 }),
      expect.objectContaining({ producto_id: 'prod-3', subtotal: 42 }),
    ]);
    expect(result.data).toEqual([
      { id: 'consumo-prod-1' },
      { id: 'consumo-prod-2' },
      { id: 'consumo-prod-3' },
    ]);
    expect(result.message).toBe('3 materiales reservados');
  });

  it('si un material falla no registra nada y dice cuál de la lista fue', async () => {
    const service = createService();
    service.createConsumoWithManager
      .mockImplementationOnce(async (_m: unknown, _w: unknown, item: any) => ({
        saved: { id: 'consumo-1', costo_unitario: 1 },
        producto: { id: item.producto_id },
        bodega: { id: item.bodega_id },
        subtotal: 1,
      }))
      .mockRejectedValueOnce(
        new ConflictException('El material no se puede usar en esta OT'),
      );

    const failure = service.createConsumosBatch('wo-1', { items });

    await expect(failure).rejects.toBeInstanceOf(HttpException);
    await failure.catch((error: HttpException) => {
      expect(error.getStatus()).toBe(409);
      expect(error.message).toBe(
        'No se reservó ningún material. Material 2 de 3: El material no se puede usar en esta OT',
      );
    });
    expect(service.createConsumoWithManager).toHaveBeenCalledTimes(2);
    expect(service.appendWorkOrderHistory).not.toHaveBeenCalled();
    expect(service.queueWorkOrderConsumoEmail).not.toHaveBeenCalled();
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('tras un egreso reserva y notifica únicamente las líneas añadidas', async () => {
    const service = createService({ hasWorkOrderMaterialIssue: jest.fn().mockResolvedValue(true) });
    const added = [items[0], { ...items[0], cantidad: 1 }];
    const actor = { username: 'supervisor' };

    await service.createConsumosBatch('wo-1', { items: added }, actor);

    expect(service.queueInventoryReservationEmail).toHaveBeenCalledTimes(1);
    expect(service.queueInventoryReservationEmail).toHaveBeenCalledWith(service.workOrder, added, actor);
    expect(service.queueWorkOrderConsumoEmail).not.toHaveBeenCalled();
  });

  it('rechaza reservar si el usuario carece de permiso de edición', async () => {
    const service = createService({
      assertCanEditWorkOrderConsumos: jest.fn().mockRejectedValue(new ForbiddenException()),
    });

    await expect(service.createConsumosBatch('wo-1', { items })).rejects.toBeInstanceOf(ForbiddenException);
    expect(service.dataSource.transaction).not.toHaveBeenCalled();
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('usa el permiso de edición de OT de proyecto para un usuario distinto del creador', async () => {
    const service = createService({ securityServiceUrl: 'https://security.example.com' });
    delete service.assertCanEditWorkOrderConsumos;
    const actor = { userId: 'editor-1', username: 'editor', roleName: 'Supervisor' };
    const workOrder = { ...service.workOrder, maintenance_kind: 'PROYECTO', created_by: 'otro-usuario' };
    const editPermission = { isReaded: true, isEdited: true };
    service.getJson = jest.fn().mockResolvedValue({ data: [{ children: [
      { urlComponent: 'work-orders', permissions: editPermission },
    ] }] });

    await expect(service.assertCanEditWorkOrderConsumos(workOrder, actor)).rejects.toBeInstanceOf(ForbiddenException);
    service.getJson.mockResolvedValue({ data: [{ children: [
      { urlComponent: 'work-orders-proyecto', permissions: editPermission },
    ] }] });
    await expect(service.assertCanEditWorkOrderConsumos(workOrder, actor)).resolves.toBeUndefined();
  });

  it('bloquea la edición de una línea aunque el egreso corresponda a otro material', async () => {
    const service = createService({ hasWorkOrderMaterialIssue: jest.fn().mockResolvedValue(true) });
    service.manager.findOne = jest.fn();

    await expect(service.updateConsumo('wo-1', 'existing', { cantidad: 3 })).rejects.toThrow('Solo puedes añadir');
    expect(service.manager.findOne).not.toHaveBeenCalled();
    expect(service.manager.save).not.toHaveBeenCalled();
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('antes del egreso edita la reserva y solo avisa por el aumento', async () => {
    const service = createService();
    const row = { ...items[0], costo_unitario: 5, subtotal: 10 };
    service.manager.findOne = jest.fn().mockResolvedValue(row);
    service.rebuildPendingReservaFromConsumos = jest.fn();

    await service.updateConsumo('wo-1', 'existing', { cantidad: 3, observacion: 'Corrección' });

    expect(row).toMatchObject({ cantidad: 3, subtotal: 15, observacion: 'Corrección' });
    expect(service.rebuildPendingReservaFromConsumos).toHaveBeenCalledWith('wo-1', 'prod-1', 'bod-1', service.manager);
    expect(service.queueInventoryReservationEmail).toHaveBeenCalledWith(service.workOrder, [
      { producto_id: 'prod-1', bodega_id: 'bod-1', cantidad: 1, observacion: 'Corrección' },
    ], undefined);
  });

  it('rechaza una lista vacía sin abrir la transacción', async () => {
    const service = createService();

    await expect(
      service.createConsumosBatch('wo-1', { items: [] }),
    ).rejects.toBeInstanceOf(BadRequestException);
    expect(service.dataSource.transaction).not.toHaveBeenCalled();
  });

  it('respeta las mismas reglas de la OT que la reserva de un material', async () => {
    const service = createService({
      assertWorkOrderAllowsMaterialReservation: jest.fn(() => {
        throw new ConflictException('La OT está cerrada');
      }),
    });

    await expect(
      service.createConsumosBatch('wo-1', { items }),
    ).rejects.toThrow('La OT está cerrada');
    expect(service.createConsumoWithManager).not.toHaveBeenCalled();
  });
});

describe('Ajustes por material en una OT con egresos', () => {
  const actor = { userId: 'editor-1', roleName: 'Tecnico' };
  function fixture(issuedQty: number) {
    const service = createService({
      hasWorkOrderMaterialIssue: jest.fn().mockResolvedValue(true),
      assertWorkOrderAnnulmentAllowed: jest.fn().mockRejectedValue(new ForbiddenException()),
      calculatePlannedAndIssuedMaterialTotals: jest.fn().mockResolvedValue({
        issuedQty, plannedQty: 300, pendingQty: 300 - issuedQty,
      }),
      rebuildPendingReservaFromConsumos: jest.fn(),
    });
    const row = { ...items[0], cantidad: '300.000000', costo_unitario: 2, observacion: 'Cable' };
    service.manager.findOne = jest.fn().mockResolvedValue(row);
    const runner = {
      manager: service.manager, connect: jest.fn(), startTransaction: jest.fn(),
      commitTransaction: jest.fn(), rollbackTransaction: jest.fn(), release: jest.fn(),
    };
    service.dataSource.createQueryRunner = () => runner;
    return { service, row, runner };
  }

  it.each([200, 300])('permite añadir con %i emitidos y avisa solo por la diferencia', async (issued) => {
    const { service, row } = fixture(issued);
    await service.updateConsumo('wo-1', 'c', { cantidad: 310, cantidad_anterior: 300 }, actor);
    expect(row).toMatchObject({ cantidad: 310, subtotal: 620, observacion: 'Cable' });
    expect(service.calculatePlannedAndIssuedMaterialTotals).toHaveBeenCalledWith(
      'wo-1', 'prod-1', 'bod-1', service.manager,
    );
    expect(service.rebuildPendingReservaFromConsumos).toHaveBeenCalledTimes(1);
    expect(service.queueInventoryReservationEmail).toHaveBeenCalledWith(
      service.workOrder, [expect.objectContaining({ cantidad: 10 })], actor,
    );
  });

  it('corrige de 200 a 100 cuando se entregaron 100 y libera la reserva sin generar otro pedido', async () => {
    const { service, row } = fixture(100);
    row.cantidad = '200.000000';
    service.calculatePlannedAndIssuedMaterialTotals.mockResolvedValueOnce({
      issuedQty: 100, plannedQty: 200, pendingQty: 100,
    }).mockResolvedValueOnce({ issuedQty: 100, plannedQty: 100, pendingQty: 0 });
    const reservation = { cantidad: 100, estado: 'RESERVADO', is_deleted: false };
    service.manager.findOne.mockResolvedValueOnce(row).mockResolvedValueOnce(reservation);
    delete service.rebuildPendingReservaFromConsumos;
    await service.updateConsumo('wo-1', 'c', { cantidad: 100, cantidad_anterior: 200 }, actor);
    expect(row).toMatchObject({ cantidad: 100, subtotal: 200, observacion: 'Cable' });
    expect(reservation).toMatchObject({ cantidad: 0, estado: 'LIBERADO', is_deleted: true });
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('mantiene el pendiente restante al corregir una de varias solicitudes del mismo material', async () => {
    const { service, row } = fixture(200);
    row.cantidad = '120';
    await service.updateConsumo('wo-1', 'c', { cantidad: 70, cantidad_anterior: 120 }, actor);
    expect(row.cantidad).toBe(70);
    expect(service.rebuildPendingReservaFromConsumos).toHaveBeenCalledTimes(1);
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('permite restar solo el pendiente en la ruta de reducción', async () => {
    const { service, row, runner } = fixture(200);
    await service.reduceConsumo('wo-1', 'c', { cantidad_restar: 100 }, actor);
    expect(row).toMatchObject({ cantidad: 200, subtotal: 400 });
    expect(runner.commitTransaction).toHaveBeenCalledTimes(1);
  });

  it.each([200, 300])('protege lo ya entregado y el borrado con %i emitidos', async (issued) => {
    const { service, runner } = fixture(issued);
    await expect(service.updateConsumo('wo-1', 'c', { cantidad: issued - 0.000001 }, actor))
      .rejects.toThrow('Solo puedes quitar la cantidad pendiente');
    for (const dto of [{ cantidad: 300 }, { cantidad: 301, observacion: 'Otra' }]) {
      await expect(service.updateConsumo('wo-1', 'c', dto, actor)).rejects.toThrow('Solo puedes ajustar');
    }
    await expect(service.deleteConsumo('wo-1', 'c', actor)).rejects.toThrow('No se puede eliminar');
    await expect(service.reduceConsumo('wo-1', 'c', { cantidad_restar: 300 - issued + 0.000001 }, actor)).rejects.toThrow('Solo puedes restar');
    expect(runner.rollbackTransaction).toHaveBeenCalledTimes(2);
    expect(service.manager.save).not.toHaveBeenCalled();
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('permite quitar sin permiso de anulación si la salida corresponde a otro producto', async () => {
    const { service, row, runner } = fixture(0);
    await service.deleteConsumo('wo-1', 'c', actor);
    expect(row).toMatchObject({ is_deleted: true });
    expect(service.rebuildPendingReservaFromConsumos).toHaveBeenCalledWith(
      'wo-1', 'prod-1', 'bod-1', runner.manager,
    );
    expect(service.assertCanEditWorkOrderConsumos).toHaveBeenCalledWith(service.workOrder, actor);
    expect(service.assertWarehouseVisibleForSucursal).toHaveBeenCalled();
    expect(service.assertWorkOrderAnnulmentAllowed).not.toHaveBeenCalled();
    expect(runner.commitTransaction).toHaveBeenCalled();
  });

  it('permite modificar una cantidad sin salida y detecta cambios concurrentes', async () => {
    const { service, row } = fixture(0);
    await service.updateConsumo('wo-1', 'c', { cantidad: 150, cantidad_anterior: 300 }, actor);
    expect(row).toMatchObject({ cantidad: 150, subtotal: 300 });
    await expect(service.updateConsumo('wo-1', 'c', { cantidad: 320, cantidad_anterior: 300 }, actor))
      .rejects.toThrow('La cantidad cambió');
    expect(service.queueInventoryReservationEmail).not.toHaveBeenCalled();
  });

  it('exige tanto la cuenta habilitada como el permiso de edición', async () => {
    const { service } = fixture(0);
    await expect(service.updateConsumo('wo-1', 'c', { cantidad: 310 }, { userId: 'otro' }))
      .rejects.toThrow('Solo puedes añadir');
    service.assertCanEditWorkOrderConsumos.mockRejectedValue(new ForbiddenException());
    await expect(service.deleteConsumo('wo-1', 'c', actor)).rejects.toBeInstanceOf(ForbiddenException);
    expect(service.manager.save).not.toHaveBeenCalled();
  });
});
