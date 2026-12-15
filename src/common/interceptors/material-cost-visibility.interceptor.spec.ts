import type { ExecutionContext } from '@nestjs/common';
import { firstValueFrom, of } from 'rxjs';
import {
  canRoleViewMaterialCosts,
  MaterialCostVisibilityInterceptor,
  stripMaterialCosts,
} from './material-cost-visibility.interceptor';

describe('material cost visibility', () => {
  it.each([
    'GERENTE GENERAL',
    'GERENCIA GENERAL',
    'ADMINISTRADOR',
    'ADMINISTRADOR DEL SISTEMA',
    'ADMIN',
    'SUPER ADMINISTRADOR',
    'SUPERADMINISTRADOR',
    'SUPER_ADMINISTRADOR',
    'SUPER_ADMIN',
    'SUPER ADMIN',
  ])('permite ver costos al rol %s', (roleName) => {
    expect(canRoleViewMaterialCosts(roleName)).toBe(true);
  });

  it.each(['SUPERVISOR', 'OPERADOR', 'BODEGUERO', '', undefined])(
    'oculta costos al rol %s',
    (roleName) => {
      expect(canRoleViewMaterialCosts(roleName)).toBe(false);
    },
  );

  it.each([
    ['9156f7a1-9d06-4275-98f5-3a6ad4f87b07', true],
    ['otro-supervisor', false],
    [undefined, false],
  ] as const)('aplica la excepción solo por identidad autenticada (%s)', async (userId, allowed) => {
    const headers = {
      'x-role-name': 'Supervisor',
      'x-user-id': userId,
      'x-user-name': 'mauro.macias',
    };
    const context = {
      switchToHttp: () => ({ getRequest: () => ({ headers, method: 'GET' }) }),
    } as ExecutionContext;
    const response = new MaterialCostVisibilityInterceptor().intercept(context, {
      handle: () => of({ cantidad: 2, precio: 12 }),
    });
    expect(await firstValueFrom(response)).toEqual(
      allowed ? { cantidad: 2, precio: 12 } : { cantidad: 2 },
    );
  });

  it('retira costos anidados sin alterar cantidades', () => {
    expect(
      stripMaterialCosts({
        cantidad: 3,
        costo_unitario: 12,
        total: 36,
        detalle: [{ subtotal: 36, stock_actual: 8 }],
        producto: { precio_venta: 18, nombre: 'Filtro' },
        paginacion: { total: 25, page: 1 },
      }),
    ).toEqual({
      cantidad: 3,
      detalle: [{ stock_actual: 8 }],
      producto: { nombre: 'Filtro' },
      paginacion: { total: 25, page: 1 },
    });
  });
});
