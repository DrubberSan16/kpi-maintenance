import { BadRequestException, ConflictException, ForbiddenException } from '@nestjs/common';
import { KpiMaintenanceService } from './kpi-maintenance.service';
import { EquipoEntity, WorkOrderEntity, WorkOrderStatusHistoryEntity, EquipoFuncionamientoHistorialEntity, PlanMantenimientoEntity, ProcedimientoPlantillaEntity } from '../entities/kpi-maintenance.entity';

const actor = { roleName: 'BODEGA', userId: '11111111-1111-4111-8111-111111111111', username: 'almacen', displayName: 'Ana Bodega' };
const procedureId = '22222222-2222-4222-8222-222222222222';
function fixture(state = 'PLANNED') {
  const wo: any = { id: 'wo', code: 'OT-42', equipment_id: 'eq', maintenance_kind: 'CEBADO', status_workflow: state, valor_json: {}, created_by: 'creador' };
  const equipment: any = { id: 'eq', estado_funcionamiento: 'FUNCIONAMIENTO' };
  const saves: any[] = [];
  const manager = {
    findOne: jest.fn(async (entity, options) => entity === EquipoEntity ? equipment : options.where.id === 'wo' ? wo : null),
    find: jest.fn().mockResolvedValue([{ id: 'entrega' }]), count: jest.fn().mockResolvedValue(1),
    create: jest.fn((_entity, value) => value), save: jest.fn(async (entity, value) => { saves.push({ entity, value: structuredClone(value) }); return value; }),
  };
  const service: any = Object.create(KpiMaintenanceService.prototype);
  Object.assign(service, {
    dataSource: { transaction: jest.fn(async callback => callback(manager)) },
    assertWorkOrderVisibleForSucursal: jest.fn(), assertWorkOrderNotBlockedByActiveAnnex: jest.fn(),
    resolveProgramacionReferenceForWorkOrder: jest.fn().mockResolvedValue({ id: 'programacion' }),
    findWorkOrderIssueMovements: jest.fn().mockResolvedValue([{ id: 'egreso', numero_documento: 'EB-42' }]),
    listWorkOrderIssueDocuments: jest.fn().mockResolvedValue({ data: [{ id: 'egreso' }] }),
    syncProgramacionExecutionFromLinkedWorkOrder: jest.fn(), syncAlertsForWorkOrder: jest.fn(),
    logger: { warn: jest.fn() }, MATERIAL_ISSUE_ROLES: ["BODEGA", "BODEGUERO", "SUPER ADMINISTRADOR", "SUPERADMINISTRADOR", "SUPER_ADMINISTRADOR", "SUPER ADMIN", "SUPER_ADMIN"],
  });
  return { service, manager, wo, equipment, saves };
}

describe('Flujo automático de OT y egreso', () => {
  it.each(['ISSUE_MOVEMENT_REQUIRED', 'ISSUE_QUANTITY_REQUIRED', 'ISSUE_SCHEDULE_REQUIRED'])(
    'devuelve la regla %s sin iniciar la OT', async code => {
      const { service, manager, wo } = fixture();
      if (code === 'ISSUE_MOVEMENT_REQUIRED') service.findWorkOrderIssueMovements.mockResolvedValue([]);
      if (code === 'ISSUE_QUANTITY_REQUIRED') manager.count.mockResolvedValue(0);
      if (code === 'ISSUE_SCHEDULE_REQUIRED') {
        wo.maintenance_kind = 'PREVENTIVO';
        service.resolveProgramacionReferenceForWorkOrder.mockResolvedValue(null);
      }
      await expect(service.confirmWorkOrderIssue('wo', actor)).rejects.toMatchObject({
        status: 400, response: { code },
      });
      expect(wo.status_workflow).toBe('PLANNED');
      expect(manager.save).not.toHaveBeenCalled();
    },
  );
  it('crea planificada e impide iniciar por una edición de estado', () => {
    const { service, wo } = fixture();
    expect(service.resolveManualWorkOrderStatus(null, 'IN_PROGRESS')).toBe('PLANNED');
    expect(() => service.resolveManualWorkOrderStatus(wo, 'IN_PROGRESS')).toThrow(ForbiddenException);
    expect(service.resolveManualWorkOrderStatus({ ...wo, status_workflow: 'IN_PROGRESS' }, 'REVIEW')).toBe('REVIEW');
    expect(() => service.resolveManualWorkOrderStatus({ ...wo, status_workflow: 'REVIEW' }, 'IN_PROGRESS')).toThrow(ForbiddenException);
  });
  it.each(['PLANNED', 'BLOCKED'])('no permite finalizar desde %s aunque tenga constancia de un egreso', state => {
    const { service, wo } = fixture(state);
    wo.valor_json.execution_start = { issue_document_ids: ['egreso'] };
    expect(() => service.resolveManualWorkOrderStatus(wo, 'CLOSED')).toThrow(/confirmar la impresión/);
  });
  it.each(['IN_PROGRESS', 'REVIEW'])('solo permite finalizar desde %s con impresión confirmada', state => {
    const { service, wo } = fixture(state);
    wo.started_at = new Date('2026-10-03T14:00:00Z');
    expect(() => service.resolveManualWorkOrderStatus(wo, 'CLOSED')).toThrow(/confirmar la impresión/);
    wo.valor_json.execution_start = { issue_document_ids: ['egreso'] };
    expect(service.resolveManualWorkOrderStatus(wo, 'CLOSED')).toBe('CLOSED');
  });
  it.each(['ADMINISTRADOR', 'GERENTE GENERAL', 'SUPERVISOR'])('no permite a %s confirmar el egreso', async roleName => {
    const { service } = fixture();
    await expect(service.confirmWorkOrderIssue('wo', { ...actor, roleName })).rejects.toThrow(ForbiddenException);
    expect(service.dataSource.transaction).not.toHaveBeenCalled();
  });
  it('imprimir el egreso de un cebado inicia la OT, captura el contador y no detiene el equipo', async () => {
    const { service, wo, equipment, saves } = fixture();
    const now = new Date();
    Object.assign(equipment, { horometro_actual: 1000.25, horometro_operativo_desde: new Date(now.getTime() - 3600000) });
    wo.valor_json = { horometro_actual: 999, horometro_anterior: 900, horas_plantilla: 1.5 };
    await service.confirmWorkOrderIssue('wo', actor);
    expect(wo.status_workflow).toBe('IN_PROGRESS');
    expect(wo.valor_json.execution_start).toMatchObject({ by_name: 'Ana Bodega', by_user_id: actor.userId, issue_document_ids: ['egreso'] });
    expect(service.resolveManualWorkOrderStatus(wo, 'CLOSED')).toBe('CLOSED');
    expect(equipment.estado_funcionamiento).toBe('FUNCIONAMIENTO');
    expect(wo.valor_json.horometro_actual).toBeCloseTo(1001.25, 3);
    expect(equipment.horometro_actual).toBe(1000.25);
    expect(wo.valor_json.horometro_anterior).toBe(900);
    expect(wo.valor_json.cebado_horometro).toMatchObject({ horas: 1.5, pendiente: true });
    expect(saves.filter(row => row.entity === WorkOrderStatusHistoryEntity)[0].value).toMatchObject({ from_status: 'PLANNED', to_status: 'IN_PROGRESS', changed_by: actor.userId });
    expect(saves.some(row => row.entity === EquipoFuncionamientoHistorialEntity || row.entity === EquipoEntity)).toBe(false);
    for (const row of saves.filter(row => [WorkOrderStatusHistoryEntity, EquipoFuncionamientoHistorialEntity].includes(row.entity))) {
      expect(row.value.id).toMatch(/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i);
    }
  });
  it.each(['PMP-A00033', 'PMP-A00010'])('la plantilla %s conserva el horómetro operativo', async (code) => {
    const { service, manager, wo, equipment, saves } = fixture();
    wo.maintenance_kind = 'PREVENTIVO';
    wo.valor_json.procedimiento_id = procedureId;
    const now = new Date();
    const runningSince = new Date(now.getTime() - 3_600_000);
    Object.assign(equipment, { horometro_actual: 1000.25, horometro_operativo_desde: runningSince });
    manager.findOne.mockImplementation(async (entity, options) => {
      if (entity === ProcedimientoPlantillaEntity) return { codigo: code };
      if (entity === EquipoEntity) return equipment;
      return options.where.id === 'wo' ? wo : null;
    });

    await service.confirmWorkOrderIssue('wo', actor);

    expect(wo.status_workflow).toBe('IN_PROGRESS');
    expect(wo.valor_json.horometro_inicio_ejecucion).toBeCloseTo(1001.25, 3);
    expect(wo.valor_json.cebado_horometro).toBeUndefined();
    expect(equipment).toMatchObject({
      estado_funcionamiento: 'FUNCIONAMIENTO',
      horometro_actual: 1000.25,
      horometro_operativo_desde: runningSince,
    });
    expect(saves.some(row => row.entity === EquipoEntity || row.entity === EquipoFuncionamientoHistorialEntity)).toBe(false);
  });
  it('al reanudar toma el código de la plantilla vinculada al plan de una OT anterior', async () => {
    const { service, manager, wo, equipment } = fixture('REVIEW');
    wo.maintenance_kind = 'PREVENTIVO';
    wo.started_at = new Date('2026-10-03T14:00:00Z');
    wo.plan_id = 'plan';
    Object.assign(manager, { findOneBy: jest.fn().mockResolvedValue({ descripcion: `[PROCEDIMIENTO:${procedureId}]` }) });
    manager.findOne.mockImplementation(async (entity, options) => {
      if (entity === ProcedimientoPlantillaEntity) return { codigo: 'PMP-A00010' };
      if (entity === EquipoEntity) return equipment;
      return options.where.id === 'wo' ? wo : null;
    });

    await service.confirmWorkOrderIssue('wo', actor);

    expect((manager as any).findOneBy).toHaveBeenCalledWith(PlanMantenimientoEntity, { id: 'plan', is_deleted: false });
    expect(equipment.estado_funcionamiento).toBe('FUNCIONAMIENTO');
  });
  it('otra plantilla preventiva todavía detiene el equipo', async () => {
    const { service, manager, wo, equipment, saves } = fixture();
    wo.maintenance_kind = 'PREVENTIVO';
    wo.valor_json.procedimiento_id = procedureId;
    manager.findOne.mockImplementation(async (entity, options) => {
      if (entity === ProcedimientoPlantillaEntity) return { codigo: 'PMP-A00034' };
      if (entity === EquipoEntity) return equipment;
      return options.where.id === 'wo' ? wo : null;
    });

    await service.confirmWorkOrderIssue('wo', actor);

    expect(equipment.estado_funcionamiento).toBe('PARADO');
    expect(saves.some(row => row.entity === EquipoFuncionamientoHistorialEntity)).toBe(true);
  });
  it('reanudar desde revisión agrega un evento y conserva el inicio y su actor originales', async () => {
    const { service, wo, saves } = fixture('REVIEW');
    wo.started_at = new Date('2026-10-03T14:00:00Z');
    wo.valor_json.execution_start = { at: wo.started_at.toISOString(), by_name: 'Inicio original' };
    await service.confirmWorkOrderIssue('wo', actor);
    expect(wo.started_at.toISOString()).toBe('2026-10-03T14:00:00.000Z');
    expect(wo.valor_json.execution_start.by_name).toBe('Inicio original');
    expect(wo.valor_json.execution_start.issue_document_ids).toEqual(['egreso']);
    expect(saves.find(row => row.entity === WorkOrderStatusHistoryEntity).value).toMatchObject({ from_status: 'REVIEW', to_status: 'IN_PROGRESS', changed_by: actor.userId, note: expect.stringContaining('reanudada') });
  });
  it.each(['IN_PROGRESS', 'CLOSED'])('reimprimir en %s no modifica el inicio ni duplica eventos', async state => {
    const { service, manager, wo } = fixture(state);
    wo.valor_json.execution_start = { issue_document_ids: ['egreso'] };
    await service.confirmWorkOrderIssue('wo', actor);
    expect(manager.save).not.toHaveBeenCalled();
    expect(service.listWorkOrderIssueDocuments).toHaveBeenCalled();
  });
  it('registra el egreso de una OT antigua en ejecución y conserva su inicio', async () => {
    const { service, manager, wo, saves } = fixture('IN_PROGRESS');
    wo.started_at = new Date('2026-10-03T14:00:00Z');
    wo.valor_json.execution_start = { at: wo.started_at.toISOString(), by_name: 'Inicio original' };
    wo.valor_json.horometro_inicio_ejecucion = 500;
    await service.confirmWorkOrderIssue('wo', actor);
    await service.confirmWorkOrderIssue('wo', actor);
    expect(wo.started_at.toISOString()).toBe('2026-10-03T14:00:00.000Z');
    expect(wo.valor_json.horometro_inicio_ejecucion).toBe(500);
    expect(wo.valor_json.execution_start).toMatchObject({ by_name: 'Inicio original', issue_document_ids: ['egreso'] });
    expect(manager.save).toHaveBeenCalledTimes(1);
    expect(saves[0].entity).toBe(WorkOrderEntity);
    expect(service.resolveManualWorkOrderStatus(wo, 'CLOSED')).toBe('CLOSED');
  });
  it('rechaza un egreso vacío sin cambiar la OT ni el equipo', async () => {
    const { service, wo, equipment, manager } = fixture();
    manager.count.mockResolvedValue(0);
    await expect(service.confirmWorkOrderIssue('wo', actor)).rejects.toThrow(BadRequestException);
    expect(wo.status_workflow).toBe('PLANNED');
    expect(equipment.estado_funcionamiento).toBe('FUNCIONAMIENTO');
    expect(manager.save).not.toHaveBeenCalled();
  });
  it('bloquea otra OT del mismo equipo antes de registrar cualquier modificación', async () => {
    const { service, manager } = fixture();
    manager.findOne.mockImplementation(async (entity, options) => entity === EquipoEntity ? { id: 'eq' } : options.where.id === 'wo' ? { id: 'wo', equipment_id: 'eq', status_workflow: 'PLANNED' } : { code: 'OT-ACTIVA' });
    await expect(service.confirmWorkOrderIssue('wo', actor)).rejects.toThrow(ConflictException);
    expect(manager.save).not.toHaveBeenCalled();
  });
  it('un administrador que editó la OT no obtiene permisos de su creador', async () => {
    const { service, wo } = fixture();
    wo.updated_by = 'administrador';
    wo.valor_json = { actor_username: 'administrador' };
    await expect(service.canActorCloseOrVoidWorkOrder(wo, { username: 'administrador', roleName: 'ADMINISTRADOR' })).resolves.toBe(false);
    await expect(service.canActorCloseOrVoidWorkOrder(wo, { username: 'creador', roleName: 'SUPERVISOR' })).resolves.toBe(true);
  });
  it('el cliente no puede reemplazar la identidad del creador ni del inicio', () => {
    const { service } = fixture();
    expect(service.protectWorkOrderLifecyclePayload({ created_by_username: 'creador', execution_start: { by_name: 'Ana' } }, { created_by_username: 'intruso', execution_start: { by_name: 'Otra' }, causa: 'Ajuste' })).toEqual({ created_by_username: 'creador', execution_start: { by_name: 'Ana' }, causa: 'Ajuste' });
  });
  it('Super Administrador puede imprimir el egreso y queda registrado como quien inició la OT', async () => {
    const { service, wo, equipment, saves } = fixture();
    const superAdmin = { ...actor, roleName: 'Súper Administrador', displayName: 'María Administradora' };
    await service.confirmWorkOrderIssue('wo', superAdmin);
    expect(wo.status_workflow).toBe('IN_PROGRESS');
    expect(wo.valor_json.execution_start).toMatchObject({ by_name: superAdmin.displayName, by_user_id: superAdmin.userId });
    expect(equipment.estado_funcionamiento).toBe('FUNCIONAMIENTO');
    expect(saves.some(row => row.entity === EquipoEntity || row.entity === EquipoFuncionamientoHistorialEntity)).toBe(false);
    expect(saves.find(row => row.entity === WorkOrderStatusHistoryEntity).value.changed_by).toBe(superAdmin.userId);
  });
  it('una salida adicional reutiliza el número y la apertura del egreso existente', async () => {
    const { service, manager, wo } = fixture('REVIEW');
    const opened = new Date('2026-10-03T15:00:00Z');
    const existing = { id: 'egreso', numero_documento: 'EB-42', fecha_movimiento: opened, bodega_origen_id: 'bod-1', observacion: 'Salida inicial' };
    service.findWorkOrderIssueMovements.mockResolvedValue([existing]);
    const repo = { save: jest.fn(async value => value), create: jest.fn() };
    Object.assign(manager, { getRepository: jest.fn(() => repo) });
    const result = await service.resolveWorkOrderIssueMovement(manager, wo, { items: [{ producto_id: 'nuevo', bodega_id: 'bod-1', cantidad: 1 }], observacion: 'Filtro adicional' }, actor.username, new Date());
    expect(result.id).toBe('egreso');
    expect(result.numero_documento).toBe('EB-42');
    expect(result.fecha_movimiento).toBe(opened);
    expect(result.updated_by).toBe(actor.username);
    expect(repo.create).not.toHaveBeenCalled();
  });
  it.each(['PLANNED', 'REVIEW'])('permite registrar salidas en %s', state => {
    const { service, wo } = fixture(state);
    expect(() => service.assertWorkOrderAllowsMaterialIssue(wo)).not.toThrow();
  });
  it('no permite nuevas salidas mientras la OT está en proceso', () => {
    const { service, wo } = fixture('IN_PROGRESS');
    expect(() => service.assertWorkOrderAllowsMaterialIssue(wo)).toThrow(ForbiddenException);
  });
});
