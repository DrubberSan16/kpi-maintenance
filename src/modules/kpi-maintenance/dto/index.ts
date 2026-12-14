import { Transform, Type } from 'class-transformer';
import {
  ArrayMinSize,
  IsArray,
  IsBoolean,
  IsDateString,
  IsDefined,
  IsEnum,
  IsNotEmpty,
  IsNumber,
  IsObject,
  IsOptional,
  IsString,
  IsUUID,
  Max,
  MaxLength,
  Min,
  ValidateIf,
  ValidateNested,
} from 'class-validator';
import { ApiProperty, ApiPropertyOptional } from '@nestjs/swagger';

/**
 * Lectura de HOROMETRO: contador de horas enteras.
 *
 * Redondea en vez de rechazar. Un 400 por un decimal romperia a cualquier
 * cliente que todavia no se haya desplegado, y "15286.5" tiene una lectura
 * obvia. Los negativos pasan tal cual para que el servicio los rechace con su
 * propio mensaje.
 */
const TransformHorometro = () =>
  Transform(({ value }) => {
    if (value === null || value === undefined || String(value).trim() === '') {
      return value;
    }
    const num = Number(value);
    return Number.isFinite(num) ? Math.round(num) : value;
  });

export enum EquipoCriticidadEnum {
  BAJA = 'BAJA',
  MEDIA = 'MEDIA',
  ALTA = 'ALTA',
  CRITICA = 'CRITICA',
}

export enum EquipoEstadoOperativoEnum {
  OPERATIVO = 'OPERATIVO',
  RESERVA = 'RESERVA',
  MPG = 'MPG',
  CORRECTIVO = 'CORRECTIVO',
  BLOQUEADA = 'BLOQUEADA',
}

export enum EquipoEstadoFuncionamientoEnum {
  FUNCIONAMIENTO = 'FUNCIONAMIENTO',
  PARADO = 'PARADO',
}

export enum EquipoComponenteCategoriaEnum {
  MOTOR = 'MOTOR',
  GENERACION = 'GENERACION',
  CONTROL = 'CONTROL',
  DISTRIBUCION = 'DISTRIBUCION',
  POTENCIA = 'POTENCIA',
  ARRANQUE = 'ARRANQUE',
  COMBUSTIBLE = 'COMBUSTIBLE',
  LUBRICACION = 'LUBRICACION',
  ADMISION = 'ADMISION',
  ENFRIAMIENTO = 'ENFRIAMIENTO',
  OTROS = 'OTROS',
}

export class EquipoQueryDto {
  @ApiPropertyOptional({ description: 'Código del equipo' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiPropertyOptional({ description: 'ID de la ubicación', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  location_id?: string;
  @ApiPropertyOptional({ description: 'ID del tipo de equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_tipo_id?: string;
  @ApiPropertyOptional({
    description:
      'GENERACION lista solo las unidades de generacion; PROYECTOS solo los proyectos; RESTO excluye a ambos. El grupo se resuelve por el nombre del tipo, no por un id fijo.',
    enum: ['GENERACION', 'PROYECTOS', 'RESTO'],
  })
  @IsOptional()
  @IsString()
  grupo?: string;
  @ApiPropertyOptional({ description: 'ID de la marca', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  marca_id?: string;
  @ApiPropertyOptional({
    description: 'Estado operativo del equipo',
    enum: EquipoEstadoOperativoEnum,
  })
  @IsOptional()
  @IsString()
  estado_operativo?: string;
  @ApiPropertyOptional({
    description: 'Nivel de criticidad del equipo',
    enum: EquipoCriticidadEnum,
  })
  @IsOptional()
  @IsString()
  criticidad?: string;
  @ApiPropertyOptional({
    description: 'Página a consultar',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  page?: number;
  @ApiPropertyOptional({
    description: 'Cantidad de registros por página',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  limit?: number;
}

export class CreateEquipoComponenteInlineDto {
  @ApiPropertyOptional({ description: 'Serie del fabricante' })
  @IsOptional()
  @IsString()
  @MaxLength(255)
  serie?: string | null;

  @ApiPropertyOptional({ description: 'ID del compartimiento existente', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  id?: string;

  @ApiPropertyOptional({ description: 'Codigo del compartimiento' })
  @IsOptional()
  @IsString()
  codigo?: string;

  @ApiProperty({ description: 'Nombre corto del compartimiento' })
  @IsString()
  @IsNotEmpty()
  nombre: string;

  @ApiPropertyOptional({ description: 'Nombre oficial del compartimiento' })
  @IsOptional()
  @IsString()
  nombre_oficial?: string;

  @ApiPropertyOptional({
    description: 'Categoria funcional del compartimiento',
    enum: EquipoComponenteCategoriaEnum,
  })
  @IsOptional()
  @Transform(({ value }) => {
    const normalized = String(value ?? '').trim().toUpperCase();
    return normalized || undefined;
  })
  @IsString()
  categoria?: string;

  @ApiPropertyOptional({ description: 'Orden visual del compartimiento', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  orden?: number;

  @ApiPropertyOptional({ description: 'Descripcion operacional del compartimiento' })
  @IsOptional()
  @IsString()
  descripcion?: string;
}

export class CreateEquipoDto {
  @ApiPropertyOptional({ description: 'Serie del fabricante' })
  @IsOptional()
  @IsString()
  @MaxLength(255)
  serie?: string | null;

  @ApiPropertyOptional({ description: 'Código único del equipo. Si no se envía, el sistema lo genera automáticamente.' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiProperty({ description: 'Nombre del equipo' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiPropertyOptional({ description: 'Nombre real o denominación completa del equipo' })
  @IsOptional()
  @IsString()
  nombre_real?: string;
  @ApiPropertyOptional({ description: 'Modelo del equipo' })
  @IsOptional()
  @IsString()
  modelo?: string;
  @ApiPropertyOptional({ description: 'Código o referencia del lubricante esperado para el equipo' })
  @IsOptional()
  @IsString()
  codigo_lubricante?: string;
  @ApiProperty({ description: 'ID del tipo de equipo', format: 'uuid' })
  @IsUUID()
  equipo_tipo_id: string;
  @ApiPropertyOptional({ description: 'ID de la ubicación', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  location_id?: string;
  @ApiPropertyOptional({ description: 'ID de la marca', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  marca_id?: string;
  @ApiPropertyOptional({
    description: 'Nivel de criticidad',
    enum: EquipoCriticidadEnum,
  })
  @IsOptional()
  @IsString()
  criticidad?: string;
  @ApiPropertyOptional({
    description: 'Estado operativo actual',
    enum: EquipoEstadoOperativoEnum,
  })
  @IsOptional()
  @IsString()
  estado_operativo?: string;
  @ApiPropertyOptional({
    description: 'Estado de funcionamiento actual (independiente del estado operativo)',
    enum: EquipoEstadoFuncionamientoEnum,
  })
  @IsOptional()
  @IsString()
  estado_funcionamiento?: string;
  @ApiProperty({
    description:
      'Horómetro manual vigente del equipo. Es la fuente exclusiva para órdenes y programaciones.',
    type: Number,
    minimum: 0,
  })
  @IsDefined()
  @TransformHorometro()
  @Type(() => Number)
  @IsNumber()
  @Min(0)
  horometro_actual: number;
  @ApiPropertyOptional({
    description: 'Indica si el equipo requiere mantenimiento por tiempo',
  })
  @IsOptional()
  @IsBoolean()
  es_servicio?: boolean;
  @ApiPropertyOptional({
    description: 'Intervalo de mantenimiento por tiempo',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  intervalo_mantenimiento_valor?: number;
  @ApiPropertyOptional({
    description: 'Unidad del intervalo por tiempo (DIAS, SEMANAS, ANIOS)',
  })
  @IsOptional()
  @IsString()
  intervalo_mantenimiento_unidad?: string;
  @ApiPropertyOptional({
    description: 'Fecha del ultimo servicio confirmado',
    format: 'date',
  })
  @IsOptional()
  @IsDateString()
  ultimo_servicio_fecha?: string;
  @ApiPropertyOptional({
    description: 'Fecha del proximo servicio calculado',
    format: 'date',
  })
  @IsOptional()
  @IsDateString()
  proximo_servicio_fecha?: string;
  @ApiPropertyOptional({ description: 'Usuario creador' })
  @IsOptional()
  @IsString()
  created_by?: string;
  @ApiPropertyOptional({ description: 'Usuario actualizador' })
  @IsOptional()
  @IsString()
  updated_by?: string;

  @ApiPropertyOptional({
    description:
      'Compartimientos o partes oficiales del equipo. Si se envian, reemplazan la configuracion actual del equipo.',
    type: () => [CreateEquipoComponenteInlineDto],
  })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => CreateEquipoComponenteInlineDto)
  componentes?: CreateEquipoComponenteInlineDto[];
}

export class UpdateEquipoDto extends CreateEquipoDto {
  /**
   * Motivo del ajuste del horometro. No es una columna del equipo: viaja hasta
   * la observacion del historial de lecturas.
   */
  @ApiPropertyOptional({
    description: 'Motivo del ajuste del horómetro, guardado en su historial',
  })
  @IsOptional()
  @IsString()
  horometro_motivo?: string;
}

export class UpdateEquipoEstadoFuncionamientoDto {
  @ApiPropertyOptional({ description: 'La parada deja el equipo en reserva' })
  @IsOptional()
  @IsBoolean()
  es_reserva?: boolean;

  @ApiProperty({
    description: 'Nuevo estado de funcionamiento del equipo',
    enum: EquipoEstadoFuncionamientoEnum,
  })
  @IsEnum(EquipoEstadoFuncionamientoEnum)
  @IsNotEmpty()
  estado_funcionamiento: EquipoEstadoFuncionamientoEnum;
}

export class ControlCebadoAceiteQueryDto {
  @IsOptional()
  @IsDateString()
  desde?: string;
  @IsOptional()
  @IsDateString()
  hasta?: string;
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
  @IsOptional()
  @Transform(({ value }) => value === 'true' ? true : value === 'false' ? false : value)
  @IsBoolean()
  solo_cebado?: boolean;
}

export class UpdateEquipoHorometroDto {
  @ApiProperty({
    description: 'Nueva lectura manual vigente del horómetro del equipo',
    type: Number,
    minimum: 0,
  })
  @IsDefined()
  @TransformHorometro()
  @Type(() => Number)
  @IsNumber()
  @Min(0)
  horometro_actual: number;
  @ApiPropertyOptional({
    description:
      'Motivo del ajuste. Obligatorio cuando la lectura baja respecto de la vigente, y reservado a Administrador y Super Administrador.',
  })
  @IsOptional()
  @IsString()
  motivo?: string;
}

export class CreateEquipoTipoDto {
  @ApiPropertyOptional({ description: 'Código único del Tipo de Equipo. Si no se envía, el sistema lo genera automáticamente.' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiProperty({ description: 'Nombre del Tipo de Equipo' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiPropertyOptional({ description: 'Descripcion del tipo de equipo' })
  @IsOptional()
  @IsString()
  descripcion?: string;
  @ApiPropertyOptional({
    description: 'ID de usuario que registra',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  registrado_por?: string;
}

export class UpdateEquipoTipoDto extends CreateEquipoTipoDto {}

export class EquipoTipoQueryDto {
  @ApiPropertyOptional({ description: 'Código del tipo de equipo' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiPropertyOptional({ description: 'Nombre del tipo de equipo' })
  @IsOptional()
  @IsString()
  nombre?: string;
  @ApiPropertyOptional({
    description: 'Página a consultar',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  page?: number;
  @ApiPropertyOptional({
    description: 'Cantidad de registros por página',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  limit?: number;
}

export class LocationQueryDto {
  @ApiPropertyOptional({ description: 'Código de la ubicación' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiPropertyOptional({ description: 'Nombre de la ubicación' })
  @IsOptional()
  @IsString()
  nombre?: string;
  @ApiPropertyOptional({ description: 'ID de la sucursal asociada', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  sucursal_id?: string;
  @ApiPropertyOptional({
    description: 'Página a consultar',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  page?: number;
  @ApiPropertyOptional({
    description: 'Cantidad de registros por página',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  limit?: number;
}

export class CreateLocationDto {
  @ApiPropertyOptional({ description: 'Código único de la ubicación. Si no se envía, el sistema lo genera automáticamente.' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiProperty({ description: 'Nombre de la ubicación' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiProperty({ description: 'ID de la sucursal asociada', format: 'uuid' })
  @IsUUID()
  sucursal_id: string;
  @ApiPropertyOptional({ description: 'Descripción de la ubicación' })
  @IsOptional()
  @IsString()
  descripcion?: string;
}

export class UpdateLocationDto extends CreateLocationDto {}

export class CreateBitacoraDto {
  @ApiProperty({ description: 'Fecha del registro en formato ISO 8601' })
  @IsDateString()
  fecha: string;
  @ApiProperty({ description: 'Lectura del horómetro', type: Number })
  @TransformHorometro()
  @Type(() => Number)
  @IsNumber()
  horometro: number;
  @ApiPropertyOptional({
    description: 'ID del estado asociado',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  estado_id?: string;
  @ApiPropertyOptional({ description: 'Observaciones del registro' })
  @IsOptional()
  @IsString()
  observaciones?: string;
  @ApiPropertyOptional({
    description: 'ID de usuario que registra',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  registrado_por?: string;
}

export class UpdateBitacoraDto extends CreateBitacoraDto {}

export class DateRangeDto {
  @ApiPropertyOptional({ description: 'Fecha de inicio del rango (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  from?: string;
  @ApiPropertyOptional({ description: 'Fecha de fin del rango (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  to?: string;
}

export class ChangeEstadoDto {
  @ApiProperty({ description: 'ID del estado a establecer', format: 'uuid' })
  @IsUUID()
  estado_id: string;
  @ApiProperty({ description: 'Fecha de inicio del estado (ISO 8601)' })
  @IsDateString()
  fecha_inicio: string;
  @ApiPropertyOptional({ description: 'Motivo del cambio de estado' })
  @IsOptional()
  @IsString()
  motivo?: string;
}

export class CreateEventoDto {
  @ApiProperty({
    enum: [
      'FALLA',
      'PARADA',
      'CAMBIO_UNIDAD',
      'INSPECCION',
      'OBSERVACION',
      'ALARMA',
    ],
    description: 'Tipo de evento',
  })
  @IsEnum([
    'FALLA',
    'PARADA',
    'CAMBIO_UNIDAD',
    'INSPECCION',
    'OBSERVACION',
    'ALARMA',
  ])
  tipo_evento: string;
  @ApiPropertyOptional({
    description: 'ID de la orden de trabajo relacionada',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  work_order_id?: string;
  @ApiPropertyOptional({ description: 'Fecha de inicio del evento (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_inicio?: string;
  @ApiPropertyOptional({ description: 'Fecha de fin del evento (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_fin?: string;
  @ApiPropertyOptional({ description: 'Severidad del evento', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  severidad?: number;
  @ApiPropertyOptional({ description: 'Descripción del evento' })
  @IsOptional()
  @IsString()
  descripcion?: string;
}

export class CreatePlanDto {
  @ApiProperty({ description: 'Código del plan' })
  @IsString()
  codigo?: string;
  @ApiProperty({ description: 'Nombre del plan' })
  @IsString()
  nombre: string;
  @ApiPropertyOptional({ description: 'Tipo de plan' })
  @IsOptional()
  @IsString()
  tipo?: string;
  @ApiPropertyOptional({ description: 'Tipo de frecuencia' })
  @IsOptional()
  @IsString()
  frecuencia_tipo?: string;
  @ApiPropertyOptional({ description: 'Valor de la frecuencia', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  frecuencia_valor?: number;
}
export class UpdatePlanDto extends CreatePlanDto {}

export class CreatePlanTareaDto {
  @ApiProperty({ description: 'Orden de ejecución de la tarea', type: Number })
  @Type(() => Number)
  @IsNumber()
  orden: number;
  @ApiProperty({ description: 'Actividad a realizar' })
  @IsString()
  actividad: string;
  @ApiPropertyOptional({ description: 'Tipo de campo de captura asociado' })
  @IsOptional()
  @IsString()
  field_type?: string;
  @ApiPropertyOptional({ description: 'Indica si la tarea es obligatoria' })
  @IsOptional()
  @IsBoolean()
  required?: boolean;
  @ApiPropertyOptional({ description: 'Metadatos operativos de la tarea' })
  @IsOptional()
  @IsObject()
  meta?: Record<string, unknown>;
}
export class UpdatePlanTareaDto extends CreatePlanTareaDto {}

export class CreateProgramacionDto {
  @ApiPropertyOptional({ description: 'Código de la programación' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiPropertyOptional({ description: 'ID del equipo; opcional para OT de proyecto', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'ID del plan operativo interno', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  plan_id?: string;
  @ApiPropertyOptional({
    description: 'ID de la orden de trabajo que ejecutará la programación',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  work_order_id?: string;
  @ApiPropertyOptional({ description: 'ID de la plantilla MPG seleccionada', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  procedimiento_id?: string;
  @ApiPropertyOptional({ description: 'Última fecha de ejecución (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  ultima_ejecucion_fecha?: string;
  @ApiPropertyOptional({
    description: 'Última ejecución en horas',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  ultima_ejecucion_horas?: number;
  @ApiPropertyOptional({ description: 'Próxima fecha estimada (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  proxima_fecha?: string;
  @ApiPropertyOptional({
    description: 'Próxima ejecución en horas',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  proxima_horas?: number;
  @ApiPropertyOptional({
    description:
      'Modo de programación. DINAMICA recalcula por frecuencia; CALENDARIO respeta la fecha u hora cargada.',
  })
  @IsOptional()
  @IsString()
  modo_programacion?: string;
  @ApiPropertyOptional({
    description: 'Origen de la programación, por ejemplo MANUAL o MENSUAL_IMPORT',
  })
  @IsOptional()
  @IsString()
  origen_programacion?: string;
  @ApiPropertyOptional({ description: 'Documento origen o nombre del archivo importado' })
  @IsOptional()
  @IsString()
  documento_origen?: string;
  @ApiPropertyOptional({ description: 'Payload auxiliar de la programación' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;
  @ApiPropertyOptional({
    description:
      'Campo legado. El servidor ignora este valor y toma el horometro manual vigente del equipo.',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_actual?: number;
  @ApiPropertyOptional({ description: 'Indica si la programacion esta activa' })
  @IsOptional()
  activo?: boolean;
}
export class UpdateProgramacionDto extends CreateProgramacionDto {}

export class ProgramacionMensualQueryDto {
  @ApiPropertyOptional({ description: 'Periodo YYYY-MM a consultar' })
  @IsOptional()
  @IsString()
  periodo?: string;
}

export class CreateProgramacionMensualDetalleDto {
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;

  @ApiPropertyOptional({ description: 'Código del equipo' })
  @IsOptional()
  @IsString()
  equipo_codigo?: string;

  @ApiProperty({ description: 'Fecha programada (ISO 8601)' })
  @IsDateString()
  fecha_programada: string;

  @ApiProperty({
    description:
      'Valor crudo del calendario, por ejemplo 325, 650, 975, R20 o una cantidad de horas',
  })
  @IsString()
  @IsNotEmpty()
  valor_crudo: string;

  @ApiPropertyOptional({
    description: 'Duracion efectiva del mantenimiento para este dia, en horas',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_mantenimiento?: number;

  @ApiPropertyOptional({
    description: 'ID de la plantilla MPG a asociar explícitamente',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  procedimiento_id?: string;

  @ApiPropertyOptional({ description: 'Observación del bloque mensual' })
  @IsOptional()
  @IsString()
  observacion?: string;

  @ApiPropertyOptional({ description: 'Payload auxiliar del detalle mensual' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;
}

export class UpdateProgramacionMensualDetalleDto {
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;

  @ApiPropertyOptional({ description: 'Código del equipo' })
  @IsOptional()
  @IsString()
  equipo_codigo?: string;

  @ApiPropertyOptional({ description: 'Fecha programada (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_programada?: string;

  @ApiPropertyOptional({
    description:
      'Valor crudo del calendario, por ejemplo 325, 650, 975, R20 o una cantidad de horas',
  })
  @IsOptional()
  @IsString()
  valor_crudo?: string;

  @ApiPropertyOptional({
    description: 'ID de la plantilla MPG a asociar explícitamente',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  procedimiento_id?: string;

  @ApiPropertyOptional({ description: 'Observación del bloque mensual' })
  @IsOptional()
  @IsString()
  observacion?: string;

  @ApiPropertyOptional({ description: 'Payload auxiliar del detalle mensual' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;

  @ApiPropertyOptional({
    description: 'Duracion efectiva del mantenimiento para este dia, en horas',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_mantenimiento?: number;

  @ApiPropertyOptional({
    description:
      'Campo legado. La OT vinculada recibe automaticamente el horometro manual vigente del equipo.',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_actual?: number;
}

export class ReprogramProgramacionMensualDetalleDto {
  @ApiProperty({ description: 'Nueva fecha programada (ISO 8601)' })
  @IsDateString()
  fecha_programada: string;

  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;

  @ApiPropertyOptional({ description: 'Código del equipo' })
  @IsOptional()
  @IsString()
  equipo_codigo?: string;

  @ApiPropertyOptional({
    description:
      'Valor crudo del calendario, por ejemplo 325, 650, 975, R20 o una cantidad de horas',
  })
  @IsOptional()
  @IsString()
  valor_crudo?: string;

  @ApiPropertyOptional({
    description: 'Duracion efectiva del mantenimiento para este dia, en horas',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_mantenimiento?: number;

  @ApiPropertyOptional({
    description: 'ID de la plantilla MPG a asociar explícitamente',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  procedimiento_id?: string;

  @ApiPropertyOptional({ description: 'Observación general del bloque mensual' })
  @IsOptional()
  @IsString()
  observacion?: string;

  @ApiProperty({
    description: 'Observación obligatoria que justifica la reprogramación',
  })
  @IsString()
  @IsNotEmpty()
  observacion_reprogramacion: string;

  @ApiPropertyOptional({
    description: 'Payload auxiliar de auditoría para la reprogramación',
  })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;

  @ApiPropertyOptional({
    description:
      'Campo legado. Al reprogramar se usa automaticamente el horometro manual vigente del equipo.',
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_actual?: number;
}

export class UpdateProgramacionMensualConfigDto {
  @ApiPropertyOptional({ description: 'Payload auxiliar del encabezado mensual' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;

  @ApiPropertyOptional({
    description:
      'Paleta de colores editable para renderizar el mensual. Las llaves recomendadas son MPG, HORAS_PROGRAMADAS, MANTENIMIENTO, SEMANAL, SINCRONIZADO y DEFAULT',
  })
  @IsOptional()
  @IsObject()
  color_palette?: Record<string, string>;
}

export class ComponenteQueryDto {
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
}

export class CreateComponenteDto {
  @ApiPropertyOptional({ description: 'Serie del fabricante' })
  @IsOptional()
  @IsString()
  @MaxLength(255)
  serie?: string | null;

  @ApiProperty({ description: 'ID del equipo', format: 'uuid' })
  @IsUUID()
  equipo_id: string;
  @ApiPropertyOptional({
    description: 'ID del componente padre',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  parent_id?: string;
  @ApiPropertyOptional({ description: 'Código del componente' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiProperty({ description: 'Nombre del componente' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiPropertyOptional({ description: 'Nombre oficial o real del componente' })
  @IsOptional()
  @IsString()
  nombre_oficial?: string;
  @ApiPropertyOptional({
    description: 'Categoria funcional del componente',
    enum: EquipoComponenteCategoriaEnum,
  })
  @IsOptional()
  @Transform(({ value }) => {
    const normalized = String(value ?? '').trim().toUpperCase();
    return normalized || undefined;
  })
  @IsString()
  categoria?: string;
  @ApiPropertyOptional({ description: 'Orden de visualizacion', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  orden?: number;
  @ApiPropertyOptional({ description: 'Descripción del componente' })
  @IsOptional()
  @IsString()
  descripcion?: string;
}

export class UpdateComponenteDto extends CreateComponenteDto {}

export class CreateFallaCatalogoDto {
  @ApiPropertyOptional({ description: 'Código de falla' })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiProperty({ description: 'Síntoma' })
  @IsString()
  @IsNotEmpty()
  sintoma: string;
  @ApiPropertyOptional({ description: 'Causa' })
  @IsOptional()
  @IsString()
  causa?: string;
  @ApiPropertyOptional({ description: 'Acción recomendada' })
  @IsOptional()
  @IsString()
  accion_recomendada?: string;
  @ApiPropertyOptional({ description: 'Tipo de equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_tipo_id?: string;
  @ApiPropertyOptional({ description: 'Severidad' })
  @IsOptional()
  @IsString()
  severidad?: string;
}

export class UpdateFallaCatalogoDto extends CreateFallaCatalogoDto {}

export class CreateLecturaEquipoDto {
  @ApiProperty({ description: 'ID del equipo', format: 'uuid' })
  @IsUUID()
  equipo_id: string;
  @ApiProperty({ description: 'Tipo de lectura' })
  @IsString()
  @IsNotEmpty()
  tipo: string;
  @ApiPropertyOptional({ description: 'Fecha (ISO)' })
  @IsOptional()
  @IsDateString()
  fecha?: string;
  @ApiPropertyOptional({ description: 'Valor numérico', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  valor?: number;
  @ApiPropertyOptional({ description: 'Valor texto' })
  @IsOptional()
  @IsString()
  valor_texto?: string;
  @ApiPropertyOptional({ description: 'Unidad' })
  @IsOptional()
  @IsString()
  unidad?: string;
  @ApiPropertyOptional({
    description: 'ID de usuario que toma lectura',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  tomado_por?: string;
  @ApiPropertyOptional({ description: 'Observación' })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class UpdateLecturaEquipoDto extends CreateLecturaEquipoDto {}

export class CreateLubricacionPuntoDto {
  @ApiProperty({ description: 'ID del equipo', format: 'uuid' })
  @IsUUID()
  equipo_id: string;
  @ApiPropertyOptional({ description: 'ID del componente', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  componente_id?: string;
  @ApiProperty({ description: 'Nombre del punto' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiPropertyOptional({ description: 'Lubricante' })
  @IsOptional()
  @IsString()
  lubricante?: string;
  @ApiPropertyOptional({ description: 'Cantidad recomendada', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  cantidad_recomendada?: number;
  @ApiPropertyOptional({ description: 'Unidad' })
  @IsOptional()
  @IsString()
  unidad?: string;
  @ApiPropertyOptional({ description: 'Tipo de frecuencia' })
  @IsOptional()
  @IsString()
  frecuencia_tipo?: string;
  @ApiPropertyOptional({ description: 'Valor de frecuencia', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  frecuencia_valor?: number;
}

export class UpdateLubricacionPuntoDto extends CreateLubricacionPuntoDto {}

export class AlertaQueryDto {
  @ApiPropertyOptional({ description: 'Estado de la alerta' })
  @IsOptional()
  @IsString()
  estado?: string;
  @ApiPropertyOptional({ description: 'Nivel de la alerta' })
  @IsOptional()
  @IsString()
  nivel?: string;
  @ApiPropertyOptional({ description: 'Categoria de la alerta' })
  @IsOptional()
  @IsString()
  categoria?: string;
  @ApiPropertyOptional({ description: 'Origen de la alerta' })
  @IsOptional()
  @IsString()
  origen?: string;
  @ApiPropertyOptional({ description: 'Tipo de alerta' })
  @IsOptional()
  @IsString()
  tipo_alerta?: string;
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'ID de la OT vinculada', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  work_order_id?: string;
  @ApiPropertyOptional({
    description: 'Página a consultar',
    minimum: 1,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  page?: number;
  @ApiPropertyOptional({
    description: 'Cantidad de registros por página',
    minimum: 1,
    maximum: 1000,
    type: Number,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  @Max(1000)
  limit?: number;
}

export class WorkOrderReservationsQueryDto {
  @ApiPropertyOptional({ description: 'ID de la bodega', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  bodega_id?: string;
  @ApiPropertyOptional({ description: 'ID de la orden de trabajo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  work_order_id?: string;
  @ApiPropertyOptional({
    description: 'Estado calculado de la reserva (RESERVADO, CONSUMIDO, LIBERADO)',
  })
  @IsOptional()
  @IsString()
  estado?: string;
  @ApiPropertyOptional({
    description: 'Texto de búsqueda libre (material, bodega, OT, equipo)',
  })
  @IsOptional()
  @IsString()
  search?: string;
}

/**
 * Solicitud de material a matriz desde el modulo de reservas de bodega.
 *
 * Identifica la linea de reserva por su triple clave; la cantidad no viaja en
 * el cuerpo a proposito: la toma el servidor de los consumos de la OT para que
 * nadie pueda pedir una cifra distinta de la que la orden necesita.
 */
export class RequestMaterialFromMatrizDto {
  @ApiProperty({ description: 'ID de la orden de trabajo', format: 'uuid' })
  @IsUUID()
  work_order_id: string;
  @ApiProperty({ description: 'ID del material solicitado', format: 'uuid' })
  @IsUUID()
  producto_id: string;
  @ApiProperty({ description: 'ID de la bodega que solicita', format: 'uuid' })
  @IsUUID()
  bodega_id: string;
}

export class WorkOrderQueryDto {
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'Estado de la orden de trabajo' })
  @IsOptional()
  @IsString()
  status_workflow?: string;
  @ApiPropertyOptional({ description: 'Tipo de mantenimiento' })
  @IsOptional()
  @IsString()
  maintenance_kind?: string;
  @ApiPropertyOptional({
    description:
      'Fecha inicial del filtro operativo (usa cierre, procesamiento o creación según disponibilidad)',
    type: String,
    format: 'date',
  })
  @IsOptional()
  @IsDateString()
  fecha_desde?: string;
  @ApiPropertyOptional({
    description:
      'Fecha final del filtro operativo (usa cierre, procesamiento o creación según disponibilidad)',
    type: String,
    format: 'date',
  })
  @IsOptional()
  @IsDateString()
  fecha_hasta?: string;
}

/**
 * Una persona contratada para una OT de Proyecto.
 *
 * Reproduce la tabla "Contratacion de personal" del formato de proyecto: cargo,
 * nombre, dias trabajados, ubicacion, valor del dia, fecha y observacion.
 */
export class WorkOrderProyectoPersonalDto {
  @ApiPropertyOptional({ description: 'ID de la fila existente', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  id?: string | null;
  @ApiPropertyOptional({ description: 'Orden de aparicion', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  orden?: number;
  @ApiProperty({ description: 'Cargo contratado (Soldador estructural, Esmerilador, ...)' })
  @IsString()
  @IsNotEmpty()
  rol: string;
  @ApiPropertyOptional({ description: 'Nombre y apellido' })
  @IsOptional()
  @IsString()
  nombre?: string | null;
  @ApiPropertyOptional({ description: 'Dias laborados', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  dias_laborados?: number;
  @ApiPropertyOptional({ description: 'Ubicacion donde trabajo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  location_id?: string | null;
  @ApiPropertyOptional({ description: 'Ubicacion escrita a mano cuando no esta en el catalogo' })
  @IsOptional()
  @IsString()
  ubicacion_texto?: string | null;
  @ApiPropertyOptional({ description: 'Valor por dia', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  valor_dia?: number;
  @ApiPropertyOptional({ description: 'Fecha del trabajo (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha?: string | null;
  @ApiPropertyOptional({ description: 'Observacion' })
  @IsOptional()
  @IsString()
  observacion?: string | null;
}

export class CreateWorkOrderDto {
  @ApiProperty({ description: 'Código único de OT' })
  @IsString()
  @IsNotEmpty()
  code: string;
  @ApiProperty({ description: 'Tipo de orden de trabajo' })
  @IsString()
  @IsNotEmpty()
  type: string;
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipment_id?: string;
  @ApiPropertyOptional({
    description: 'ID del compartimiento o parte del equipo',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  equipo_componente_id?: string;
  @ApiPropertyOptional({
    description: 'IDs de los compartimientos o partes del equipo (multiple)',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  @IsUUID(undefined, { each: true })
  equipo_componente_ids?: string[];
  @ApiPropertyOptional({ description: 'ID del plan', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  plan_id?: string;
  @ApiPropertyOptional({ description: 'ID de la plantilla MPG', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  procedimiento_id?: string;
  @ApiPropertyOptional({ description: 'Valor estructurado en json' })
  @IsOptional()
  @IsObject()
  valor_json?: Record<string, unknown>;
  @ApiProperty({ description: 'Título de la OT' })
  @IsString()
  @IsNotEmpty()
  title: string;
  @ApiPropertyOptional({ description: 'Descripción de la OT' })
  @IsOptional()
  @IsString()
  description?: string;
  @ApiPropertyOptional({ description: 'Estado de workflow inicial' })
  @IsOptional()
  @IsString()
  status_workflow?: string;
  @ApiPropertyOptional({ description: 'Prioridad', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  priority?: number;
  @ApiPropertyOptional({ description: 'Tipo de proveedor' })
  @IsOptional()
  @IsString()
  provider_type?: string;
  @ApiPropertyOptional({ description: 'Tipo de mantenimiento' })
  @IsOptional()
  @IsString()
  maintenance_kind?: string;
  @ApiPropertyOptional({ description: 'Indica si la OT es emergente' })
  @IsOptional()
  @IsBoolean()
  is_emergency?: boolean;
  @ApiPropertyOptional({ description: 'Clase de la OT Proyecto: OVERHAUL o Normal. Se fija al crear' })
  @IsOptional()
  @IsBoolean()
  is_overhaul?: boolean;
  @ApiPropertyOptional({ description: 'Motivo por el que la OT es emergente' })
  @IsOptional()
  @IsString()
  emergency_reason?: string;
  @ApiPropertyOptional({
    description: 'Hora real de inicio para una OT emergente (ISO 8601)',
  })
  @IsOptional()
  @IsDateString()
  hora_inicio?: string;
  @ApiPropertyOptional({
    description: 'Hora real de fin para una OT emergente (ISO 8601)',
  })
  @IsOptional()
  @IsDateString()
  hora_fin?: string;
  @ApiPropertyOptional({ description: 'Requiere permiso de seguridad' })
  @IsOptional()
  @IsBoolean()
  safety_permit_required?: boolean;
  @ApiPropertyOptional({ description: 'Código permiso de seguridad' })
  @IsOptional()
  @IsString()
  safety_permit_code?: string;
  @ApiPropertyOptional({
    description: 'ID de tercero proveedor',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  vendor_id?: string;
  @ApiPropertyOptional({
    description: 'ID de solicitud de compra',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  purchase_request_id?: string;
  @ApiPropertyOptional({
    description: 'ID de la alerta que origina la OT',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  alerta_id?: string;
  @ApiPropertyOptional({
    description: 'ID de la orden anexada o bloqueante',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  blocked_by_work_order_id?: string;
  @ApiPropertyOptional({ description: 'Motivo del bloqueo o anexo' })
  @IsOptional()
  @IsString()
  blocked_reason?: string;
  @ApiPropertyOptional({
    description:
      'Solo OT de Proyecto: ubicaciones donde se ejecuta el proyecto',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  @IsUUID(undefined, { each: true })
  proyecto_ubicacion_ids?: string[];
  @ApiPropertyOptional({
    description: 'Solo OT de Proyecto: bodegas donde se ejecuta el proyecto',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  @IsUUID(undefined, { each: true })
  proyecto_bodega_ids?: string[];
  @ApiPropertyOptional({
    description: 'Solo OT de Proyecto: personal eventual contratado',
    type: [WorkOrderProyectoPersonalDto],
  })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => WorkOrderProyectoPersonalDto)
  proyecto_personal?: WorkOrderProyectoPersonalDto[];
}

export class AnnulWorkOrderDto {
  @ApiPropertyOptional({
    description:
      'Motivo de la anulacion; queda registrado en el historial de la OT y en las observaciones del kardex de reverso',
  })
  @IsOptional()
  @IsString()
  motivo?: string;
}

export class UpdateWorkOrderDto {
  @ApiPropertyOptional({ description: 'Estado de workflow de la OT' })
  @IsOptional()
  @IsString()
  status_workflow?: string;
  @ApiPropertyOptional({ description: 'Tipo de mantenimiento de la OT' })
  @IsOptional()
  @IsString()
  maintenance_kind?: string;
  @ApiPropertyOptional({ description: 'Indica si la OT es emergente' })
  @IsOptional()
  @IsBoolean()
  is_emergency?: boolean;
  @ApiPropertyOptional({ description: 'Clase OVERHAUL de la OT Proyecto, conservada al editar' })
  @IsOptional()
  @IsBoolean()
  is_overhaul?: boolean;
  @ApiPropertyOptional({ description: 'Motivo por el que la OT es emergente' })
  @IsOptional()
  @IsString()
  emergency_reason?: string;
  @ApiPropertyOptional({
    description: 'Hora real de inicio para una OT emergente (ISO 8601)',
  })
  @IsOptional()
  @IsDateString()
  hora_inicio?: string;
  @ApiPropertyOptional({
    description: 'Hora real de fin para una OT emergente (ISO 8601)',
  })
  @IsOptional()
  @IsDateString()
  hora_fin?: string;
  @ApiPropertyOptional({ description: 'Prioridad', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  priority?: number;
  @ApiPropertyOptional({
    description: 'ID de responsable asignado',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  assigned_to?: string;
  @ApiPropertyOptional({ description: 'Fecha inicio programada (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  scheduled_start?: string;
  @ApiPropertyOptional({ description: 'Fecha fin programada (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  scheduled_end?: string;
  @ApiPropertyOptional({ description: 'Fecha inicio real (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  started_at?: string;
  @ApiPropertyOptional({ description: 'Fecha cierre real (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  closed_at?: string;  
  @ApiPropertyOptional({ description: 'Valor estructurado en json' })
  @IsOptional()
  @IsObject()
  valor_json?: Record<string, unknown>;
  @ApiPropertyOptional({
    description: 'ID del compartimiento o parte del equipo',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  equipo_componente_id?: string;
  @ApiPropertyOptional({
    description: 'IDs de los compartimientos o partes del equipo (multiple)',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  @IsUUID(undefined, { each: true })
  equipo_componente_ids?: string[];
  @ApiPropertyOptional({ description: 'ID de la plantilla MPG', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  procedimiento_id?: string;
  @ApiPropertyOptional({
    description: 'ID de la orden anexada o bloqueante',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  blocked_by_work_order_id?: string | null;
  @ApiPropertyOptional({ description: 'Motivo del bloqueo o anexo' })
  @IsOptional()
  @IsString()
  blocked_reason?: string;
  @ApiPropertyOptional({
    description:
      'Solo OT de Proyecto: ubicaciones donde se ejecuta el proyecto',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  @IsUUID(undefined, { each: true })
  proyecto_ubicacion_ids?: string[];
  @ApiPropertyOptional({
    description: 'Solo OT de Proyecto: bodegas donde se ejecuta el proyecto',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  @IsUUID(undefined, { each: true })
  proyecto_bodega_ids?: string[];
  @ApiPropertyOptional({
    description: 'Solo OT de Proyecto: personal eventual contratado',
    type: [WorkOrderProyectoPersonalDto],
  })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => WorkOrderProyectoPersonalDto)
  proyecto_personal?: WorkOrderProyectoPersonalDto[];
}

export class CreateConsumoDto {
  @ApiProperty({ description: 'ID del producto consumido', format: 'uuid' })
  @IsUUID()
  producto_id: string;
  @ApiProperty({ description: 'ID de la bodega', format: 'uuid' })
  @IsUUID()
  bodega_id: string;
  @ApiProperty({
    description: 'Cantidad consumida',
    type: Number,
    minimum: 0.000001,
  })
  @Type(() => Number)
  @IsNumber()
  @Min(0.000001)
  cantidad: number;
  @ApiPropertyOptional({
    description: 'Campo conservado por compatibilidad. El costo del consumo se obtiene automáticamente de Inventario según bodega y producto.',
    type: Number,
    minimum: 0,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(0)
  costo_unitario?: number;
  @ApiPropertyOptional({ description: 'Observación del consumo' })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class CreateConsumosBatchDto {
  @ApiProperty({
    description:
      'Materiales a reservar en la orden de trabajo. Se reservan todos o ninguno.',
    type: [CreateConsumoDto],
  })
  @IsArray()
  @ArrayMinSize(1)
  @ValidateNested({ each: true })
  @Type(() => CreateConsumoDto)
  items: CreateConsumoDto[];
}

export class ReduceConsumoDto {
  @ApiProperty({
    description:
      'Cantidad pendiente que se resta de la solicitud. Nunca puede afectar una cantidad que ya tuvo salida.',
    type: Number,
    minimum: 0.000001,
  })
  @Type(() => Number)
  @IsNumber()
  @Min(0.000001)
  cantidad_restar: number;
}

export class UpdateConsumoDto {
  @ApiPropertyOptional({ description: 'Cantidad de la fila al abrir el editor' })
  @IsOptional()
  @Type(() => Number)
  @IsNumber({ maxDecimalPlaces: 6 })
  cantidad_anterior?: number;

  @ApiProperty({ description: 'Cantidad solicitada', minimum: 0.000001 })
  @Type(() => Number)
  @IsNumber({ maxDecimalPlaces: 6 })
  @Min(0.000001)
  cantidad: number;

  @ApiPropertyOptional({ description: 'Observación de la solicitud' })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class IssueMaterialItemDto {
  @ApiProperty({ description: 'ID del producto a descontar', format: 'uuid' })
  @IsUUID()
  producto_id: string;
  @ApiProperty({ description: 'ID de la bodega origen', format: 'uuid' })
  @IsUUID()
  bodega_id: string;
  @ApiProperty({
    description: 'Cantidad a descontar',
    type: Number,
    minimum: 0.0001,
  })
  @Type(() => Number)
  @IsNumber()
  @Min(0.0001)
  cantidad: number;

  @ApiPropertyOptional({
    description:
      'Condicion del material a descontar. CRITICO se aplica cuando nuevo y usado estan agotados.',
    enum: ['NUEVO', 'USADO', 'CRITICO'],
    default: 'NUEVO',
  })
  @IsOptional()
  @IsString()
  condicion_material?: string;
}

export class IssueMaterialsDto {
  @ApiProperty({
    description: 'Listado de materiales a consumir',
    type: [IssueMaterialItemDto],
  })
  @ValidateNested({ each: true })
  @Type(() => IssueMaterialItemDto)
  items: IssueMaterialItemDto[];
  @ApiPropertyOptional({
    description: 'Observación general de la salida de materiales',
  })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class ScrapMaterialItemDto {
  @ApiProperty({ description: 'ID del producto a enviar a chatarra', format: 'uuid' })
  @IsUUID()
  producto_id: string;

  @ApiProperty({
    description: 'Cantidad a mover hacia bodega chatarra',
    type: Number,
    minimum: 0.0001,
  })
  @Type(() => Number)
  @IsNumber()
  @Min(0.0001)
  cantidad: number;

  @ApiPropertyOptional({ description: 'Observación del ítem desechado' })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class ScrapMaterialsDto {
  @ApiProperty({ description: 'ID de la bodega origen operativa', format: 'uuid' })
  @IsUUID()
  bodega_origen_id: string;

  @ApiProperty({
    description: 'Listado de materiales a enviar a chatarra',
    type: [ScrapMaterialItemDto],
  })
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => ScrapMaterialItemDto)
  items: ScrapMaterialItemDto[];

  @ApiPropertyOptional({
    description: 'Observación general del movimiento a chatarra',
  })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class CreateWorkOrderTareaDto {
  @ApiProperty({ description: 'ID del plan', format: 'uuid' })
  @IsUUID()
  plan_id: string;
  @ApiProperty({ description: 'ID de la tarea de plan', format: 'uuid' })
  @IsUUID()
  tarea_id: string;
  @ApiPropertyOptional({ description: 'Valor booleano' })
  @IsOptional()
  @IsBoolean()
  valor_boolean?: boolean;
  @ApiPropertyOptional({ description: 'Valor numérico', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  valor_numeric?: number;
  @ApiPropertyOptional({ description: 'Valor textual' })
  @IsOptional()
  @IsString()
  valor_text?: string;
  @ApiPropertyOptional({ description: 'Valor estructurado en json' })
  @IsOptional()
  @IsObject()
  valor_json?: Record<string, unknown>;
  @ApiPropertyOptional({ description: 'Observación de la ejecución' })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class UpdateWorkOrderTareaDto {
  @ApiPropertyOptional({ description: 'Valor booleano' })
  @IsOptional()
  @IsBoolean()
  valor_boolean?: boolean;
  @ApiPropertyOptional({ description: 'Valor numérico', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  valor_numeric?: number;
  @ApiPropertyOptional({ description: 'Valor textual' })
  @IsOptional()
  @IsString()
  valor_text?: string;
  @ApiPropertyOptional({ description: 'Valor estructurado en json' })
  @IsOptional()
  @IsObject()
  valor_json?: Record<string, unknown>;
  @ApiPropertyOptional({ description: 'Observación de la ejecución' })
  @IsOptional()
  @IsString()
  observacion?: string;
  @ApiPropertyOptional({ description: 'Estado de registro' })
  @IsOptional()
  @IsString()
  status?: string;
}

export class UploadWorkOrderAdjuntoDto {
  @ApiPropertyOptional({ description: 'Tipo de adjunto', default: 'EVIDENCIA' })
  @IsOptional()
  @IsString()
  tipo?: string;
  @ApiProperty({ description: 'Nombre original del archivo (ej. foto1.jpg)' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiProperty({ description: 'Contenido codificado en base64 (sin data-url)' })
  @IsString()
  @IsNotEmpty()
  contenido_base64: string;
  @ApiPropertyOptional({
    description: 'Mime type del archivo (ej. image/jpeg, application/pdf)',
  })
  @IsOptional()
  @IsString()
  mime_type?: string;
  @ApiPropertyOptional({ description: 'Metadatos del archivo en formato json' })
  @IsOptional()
  @IsObject()
  meta?: Record<string, unknown>;
}

export class WorkOrderAdjuntoQueryDto {
  @ApiPropertyOptional({ description: 'Filtrar por tipo de adjunto' })
  @IsOptional()
  @IsString()
  tipo?: string;
}

export class ProcedimientoActividadDto {
  @ApiPropertyOptional({ description: 'Orden de la actividad', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  orden?: number;
  @ApiPropertyOptional({ description: 'Fase del procedimiento' })
  @IsOptional()
  @IsString()
  fase?: string;
  @ApiProperty({ description: 'Actividad principal' })
  @IsString()
  @IsNotEmpty()
  actividad: string;
  @ApiPropertyOptional({ description: 'Detalle operativo' })
  @IsOptional()
  @IsString()
  detalle?: string;
  @ApiPropertyOptional({ description: 'Requiere permiso de trabajo' })
  @IsOptional()
  @IsBoolean()
  requiere_permiso?: boolean;
  @ApiPropertyOptional({ description: 'Requiere uso obligatorio de EPP' })
  @IsOptional()
  @IsBoolean()
  requiere_epp?: boolean;
  @ApiPropertyOptional({ description: 'Requiere bloqueo o aislamiento' })
  @IsOptional()
  @IsBoolean()
  requiere_bloqueo?: boolean;
  @ApiPropertyOptional({ description: 'Requiere evidencia' })
  @IsOptional()
  @IsBoolean()
  requiere_evidencia?: boolean;
  @ApiPropertyOptional({ description: 'Metadatos de la actividad' })
  @IsOptional()
  @IsObject()
  meta?: Record<string, unknown>;
}

export class CreateProcedimientoPlantillaDto {
  @ValidateIf(
    (_obj, value) =>
      value !== undefined && value !== null && String(value).trim() !== '',
  )
  @ApiProperty({ description: 'Código de la plantilla' })
  @IsString()
  @IsNotEmpty()
  codigo?: string;
  @ApiProperty({ description: 'Nombre de la plantilla' })
  @IsString()
  @IsNotEmpty()
  nombre: string;
  @ApiProperty({ description: 'Tipo de proceso principal' })
  @IsString()
  @IsNotEmpty()
  tipo_proceso: string;
  @ApiPropertyOptional({ description: 'Documento o código fuente' })
  @IsOptional()
  @IsString()
  documento_referencia?: string;
  @ApiPropertyOptional({ description: 'Versión documental' })
  @IsOptional()
  @IsString()
  version?: string;
  @ApiPropertyOptional({ description: 'Clase de mantenimiento' })
  @IsOptional()
  @IsString()
  clase_mantenimiento?: string;
  @ApiPropertyOptional({ description: 'Frecuencia en horas', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  frecuencia_horas?: number;
  @ApiPropertyOptional({ description: 'Objetivo del procedimiento' })
  @IsOptional()
  @IsString()
  objetivo?: string;
  @ApiPropertyOptional({ description: 'Listado de precauciones', type: [String] })
  @IsOptional()
  @IsArray()
  precauciones?: string[];
  @ApiPropertyOptional({ description: 'Herramientas requeridas', type: [String] })
  @IsOptional()
  @IsArray()
  herramientas?: string[];
  @ApiPropertyOptional({ description: 'Materiales requeridos', type: [String] })
  @IsOptional()
  @IsArray()
  materiales?: string[];
  @ApiPropertyOptional({ description: 'Responsabilidades asociadas', type: [String] })
  @IsOptional()
  @IsArray()
  responsabilidades?: string[];
  @ApiPropertyOptional({ description: 'Actividades de la plantilla', type: [ProcedimientoActividadDto] })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => ProcedimientoActividadDto)
  actividades?: ProcedimientoActividadDto[];
  @ApiPropertyOptional({
    description: 'Bodega asociada a la plantilla',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  bodega_id?: string;
  @ApiPropertyOptional({ description: 'Codigo referencial del compartimiento' })
  @IsOptional()
  @IsString()
  compartimiento_codigo_referencia?: string;
  @ApiPropertyOptional({
    description: 'Nombre oficial del compartimiento o parte objetivo',
  })
  @IsOptional()
  @IsString()
  compartimiento_nombre_oficial?: string;
  @ApiPropertyOptional({
    description: 'Solo plantillas PROYECTO: empresa que ejecuta el proyecto',
  })
  @IsOptional()
  @IsString()
  empresa?: string;
  @ApiPropertyOptional({
    description: 'Solo plantillas PROYECTO: objetivos especificos',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  objetivos_especificos?: string[];
  @ApiPropertyOptional({
    description: 'Solo plantillas PROYECTO: metodologia aplicable',
  })
  @IsOptional()
  @IsString()
  metodologia?: string;
  @ApiPropertyOptional({
    description: 'Solo plantillas PROYECTO: actividades de alcance',
    type: [String],
  })
  @IsOptional()
  @IsArray()
  alcance?: string[];
  @ApiPropertyOptional({
    description:
      'Solo plantillas PROYECTO: roles a contratar [{rol, cantidad, valor_dia}]. Los materiales no se definen aqui porque en un proyecto son variables.',
    type: [Object],
  })
  @IsOptional()
  @IsArray()
  personal_requerido?: Array<Record<string, unknown>>;
}

export class UpdateProcedimientoPlantillaDto extends CreateProcedimientoPlantillaDto {}

export class AnalisisLubricanteDetalleDto {
  @ApiProperty({ description: 'Compartimento analizado' })
  @IsString()
  @IsNotEmpty()
  compartimento: string;
  @ApiPropertyOptional({ description: 'Número de muestra' })
  @IsOptional()
  @IsString()
  numero_muestra?: string;
  @ApiProperty({ description: 'Parámetro evaluado' })
  @IsString()
  @IsNotEmpty()
  parametro: string;
  @ApiPropertyOptional({ description: 'Resultado numérico', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  resultado_numerico?: number;
  @ApiPropertyOptional({ description: 'Resultado textual' })
  @IsOptional()
  @IsString()
  resultado_texto?: string;
  @ApiPropertyOptional({ description: 'Unidad del parámetro' })
  @IsOptional()
  @IsString()
  unidad?: string;
  @ApiPropertyOptional({ description: 'Valor de línea base', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  linea_base?: number;
  @ApiPropertyOptional({ description: 'Nivel de alerta' })
  @IsOptional()
  @IsString()
  nivel_alerta?: string;
  @ApiPropertyOptional({ description: 'Tendencia del parámetro', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  tendencia?: number;
  @ApiPropertyOptional({ description: 'Observación' })
  @IsOptional()
  @IsString()
  observacion?: string;
  @ApiPropertyOptional({ description: 'Orden de visualización', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  orden?: number;
}

export class CreateAnalisisLubricanteDto {
  @ApiProperty({
    description: 'ID del producto de inventario marcado como aceite',
    format: 'uuid',
  })
  @IsUUID()
  @IsDefined()
  @IsNotEmpty()
  producto_id?: string;

  @ValidateIf(
    (_obj, value) =>
      value !== undefined && value !== null && String(value).trim() !== '',
  )
  @ApiPropertyOptional({ description: 'Código del análisis' })
  @IsString()
  @IsNotEmpty()
  codigo?: string;
  @ApiPropertyOptional({ description: 'Cliente asociado' })
  @IsOptional()
  @IsString()
  cliente?: string;
  @ApiProperty({ description: 'ID del equipo analizado', format: 'uuid' })
  @IsDefined()
  @IsNotEmpty()
  @IsUUID()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'Lubricante' })
  @IsOptional()
  @IsString()
  lubricante?: string;
  @ApiPropertyOptional({ description: 'Marca del lubricante' })
  @IsOptional()
  @IsString()
  marca_lubricante?: string;
  @ApiPropertyOptional({ description: 'Código de equipo' })
  @IsOptional()
  @IsString()
  equipo_codigo?: string;
  @ApiPropertyOptional({ description: 'Nombre de equipo' })
  @IsOptional()
  @IsString()
  equipo_nombre?: string;
  @ApiPropertyOptional({ description: 'Compartimento principal' })
  @IsOptional()
  @IsString()
  compartimento_principal?: string;
  @ApiPropertyOptional({ description: 'Fecha de muestra (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_muestra?: string;
  @ApiPropertyOptional({ description: 'Fecha de reporte (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_reporte?: string;
  @ApiPropertyOptional({ description: 'Diagnóstico general' })
  @IsOptional()
  @IsString()
  diagnostico?: string;
  @ApiPropertyOptional({ description: 'Estado del diagnóstico' })
  @IsOptional()
  @IsString()
  estado_diagnostico?: string;
  @ApiPropertyOptional({ description: 'Documento origen' })
  @IsOptional()
  @IsString()
  documento_origen?: string;
  @ApiPropertyOptional({ description: 'Payload de soporte' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;
  @ApiPropertyOptional({ description: 'Detalle del análisis', type: [AnalisisLubricanteDetalleDto] })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => AnalisisLubricanteDetalleDto)
  detalles?: AnalisisLubricanteDetalleDto[];
}

export class UpdateAnalisisLubricanteDto extends CreateAnalisisLubricanteDto {}

export class ImportAnalisisLubricanteBatchDto {
  @ApiPropertyOptional({ description: 'Nombre del archivo fuente' })
  @IsOptional()
  @IsString()
  source_file_name?: string;

  @ApiPropertyOptional({
    description:
      'Si es true, actualiza registros existentes que coincidan con la identidad funcional de la muestra',
  })
  @IsOptional()
  @IsBoolean()
  upsert_existing?: boolean;

  @ApiProperty({
    description: 'Análisis extraídos desde el Excel para importar en lote',
    type: [CreateAnalisisLubricanteDto],
  })
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => CreateAnalisisLubricanteDto)
  analyses: CreateAnalisisLubricanteDto[];
}

export class PurgeAnalisisLubricanteDto {
  @ApiProperty({
    description:
      'Frase de confirmación para ejecutar el borrado físico masivo del módulo',
    example: 'ELIMINAR TODO',
  })
  @IsString()
  @IsNotEmpty()
  confirmation: string;

  @ApiPropertyOptional({
    description: 'Usuario que solicita la purga masiva',
  })
  @IsOptional()
  @IsString()
  requested_by?: string;

  @ApiPropertyOptional({
    description:
      'Si es true, elimina también los archivos y logs de importación guardados en servidor',
  })
  @IsOptional()
  @IsBoolean()
  purge_import_jobs?: boolean;
}

export class AnalisisLubricanteCatalogQueryDto {
  @ApiPropertyOptional({
    description: 'Texto de búsqueda para lubricante, marca o código asociado',
  })
  @IsOptional()
  @IsString()
  search?: string;
}

export class AnalisisLubricanteDashboardQueryDto {
  @ApiPropertyOptional({
    description:
      'Código del análisis usado para resolver el lubricante seleccionado',
  })
  @IsOptional()
  @IsString()
  codigo?: string;
  @ApiPropertyOptional({ description: 'Nombre o código del lubricante' })
  @IsOptional()
  @IsString()
  lubricante?: string;
  @ApiPropertyOptional({ description: 'Marca del lubricante' })
  @IsOptional()
  @IsString()
  marca_lubricante?: string;
  @ApiPropertyOptional({ description: 'ID del equipo asociado al análisis' })
  @IsOptional()
  @IsString()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'Código del equipo asociado al análisis' })
  @IsOptional()
  @IsString()
  equipo_codigo?: string;
  @ApiPropertyOptional({ description: 'Nombre del equipo asociado al análisis' })
  @IsOptional()
  @IsString()
  equipo_nombre?: string;
  @ApiPropertyOptional({ description: 'Modelo del equipo asociado al análisis' })
  @IsOptional()
  @IsString()
  equipo_modelo?: string;
  @ApiPropertyOptional({ description: 'Compartimento a filtrar' })
  @IsOptional()
  @IsString()
  compartimento?: string;
  @ApiPropertyOptional({
    description:
      'Periodo sugerido para el dashboard: SEMANAL, MENSUAL, ANUAL o PERSONALIZADO',
  })
  @IsOptional()
  @IsString()
  periodo?: string;
  @ApiPropertyOptional({ description: 'Fecha de inicio del rango (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  from?: string;
  @ApiPropertyOptional({ description: 'Fecha de fin del rango (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  to?: string;
}

export class AnalisisAceiteKpiQueryDto {
  @ApiPropertyOptional({
    description: 'ID del material/aceite a analizar',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  producto_id?: string;

  @ApiPropertyOptional({
    description:
      'Periodo del KPI: DIARIO, SEMANAL, MENSUAL, ANUAL o PERSONALIZADO',
  })
  @IsOptional()
  @IsString()
  periodo?: string;

  @ApiPropertyOptional({
    description:
      'Fecha de referencia para el cálculo semanal o para inferir mes/año (ISO 8601)',
  })
  @IsOptional()
  @IsDateString()
  reference_date?: string;

  @ApiPropertyOptional({
    description: 'Año a consultar cuando el periodo es mensual o anual',
    type: Number,
    minimum: 2000,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(2000)
  year?: number;

  @ApiPropertyOptional({
    description: 'Mes a consultar cuando el periodo es mensual (1-12)',
    type: Number,
    minimum: 1,
    maximum: 12,
  })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  @Max(12)
  month?: number;

  @ApiPropertyOptional({ description: 'Fecha de inicio personalizada (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  from?: string;

  @ApiPropertyOptional({ description: 'Fecha de fin personalizada (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  to?: string;

  @ApiPropertyOptional({
    description: 'Filtrar solo ordenes de trabajo de tipo CEBADO',
    type: Boolean,
  })
  @IsOptional()
  @Transform(({ value }) =>
    value === true ||
    String(value ?? '')
      .trim()
      .toLowerCase() === 'true' ||
    String(value ?? '').trim() === '1',
  )
  @IsBoolean()
  solo_cebado?: boolean;
}

export class CronogramaSemanalDetalleDto {
  @ApiProperty({ description: 'Día de la semana' })
  @IsString()
  @IsNotEmpty()
  dia_semana: string;
  @ApiPropertyOptional({ description: 'Fecha de la actividad (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_actividad?: string;
  @ApiPropertyOptional({ description: 'Hora de inicio HH:mm:ss' })
  @IsOptional()
  @IsString()
  hora_inicio?: string;
  @ApiPropertyOptional({ description: 'Hora de fin HH:mm:ss' })
  @IsOptional()
  @IsString()
  hora_fin?: string;
  @ApiPropertyOptional({ description: 'Tipo de proceso del bloque' })
  @IsOptional()
  @IsString()
  tipo_proceso?: string;
  @ApiProperty({ description: 'Actividad planificada' })
  @IsString()
  @IsNotEmpty()
  actividad: string;
  @ApiPropertyOptional({ description: 'Orden de trabajo a ejecutar' })
  @IsOptional()
  @IsUUID()
  work_order_id?: string;
  @ApiPropertyOptional({ description: 'Horas asignadas al bloque', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_asignadas?: number;
  @ApiPropertyOptional({ description: 'Área responsable' })
  @IsOptional()
  @IsString()
  responsable_area?: string;
  @ApiPropertyOptional({ description: 'Código del equipo' })
  @IsOptional()
  @IsString()
  equipo_codigo?: string;
  @ApiPropertyOptional({ description: 'Observación' })
  @IsOptional()
  @IsString()
  observacion?: string;
  @ApiPropertyOptional({ description: 'Orden de visualización', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  orden?: number;
}

export class CreateCronogramaSemanalDto {
  @ApiProperty({ description: 'Código del cronograma' })
  @IsString()
  @IsNotEmpty()
  codigo: string;
  @ApiProperty({ description: 'Fecha de inicio de semana (ISO 8601)' })
  @IsDateString()
  fecha_inicio: string;
  @ApiProperty({ description: 'Fecha de fin de semana (ISO 8601)' })
  @IsDateString()
  fecha_fin: string;
  @ApiPropertyOptional({ description: 'ID de la sucursal asociada', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  sucursal_id?: string;
  @ApiPropertyOptional({ description: 'Locación' })
  @IsOptional()
  @IsString()
  locacion?: string;
  @ApiPropertyOptional({ description: 'Referencia de orden o contrato' })
  @IsOptional()
  @IsString()
  referencia_orden?: string;
  @ApiPropertyOptional({ description: 'Documento origen' })
  @IsOptional()
  @IsString()
  documento_origen?: string;
  @ApiPropertyOptional({ description: 'Resumen del cronograma' })
  @IsOptional()
  @IsString()
  resumen?: string;
  @ApiPropertyOptional({ description: 'Payload auxiliar' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;
  @ApiPropertyOptional({ description: 'Bloques del cronograma', type: [CronogramaSemanalDetalleDto] })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => CronogramaSemanalDetalleDto)
  detalles?: CronogramaSemanalDetalleDto[];
}

export class UpdateCronogramaSemanalDto extends CreateCronogramaSemanalDto {}

export class ReporteOperacionDiariaUnidadDto {
  @ApiProperty({ description: 'Código del equipo' })
  @IsString()
  @IsNotEmpty()
  equipo_codigo: string;
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'Fabricante' })
  @IsOptional()
  @IsString()
  fabricante?: string;
  @ApiPropertyOptional({ description: 'Modo de operación' })
  @IsOptional()
  @IsString()
  modo_operacion?: string;
  @ApiPropertyOptional({ description: 'Carga en kW', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  carga_kw?: number;
  @ApiPropertyOptional({ description: 'Horómetro actual', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_actual?: number;
  @ApiPropertyOptional({ description: 'Horómetro de inicio', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_inicio?: number;
  @ApiPropertyOptional({ description: 'Horas de operación', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_operacion?: number;
  @ApiPropertyOptional({ description: 'MPG actual', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  mpg_actual?: number;
  @ApiPropertyOptional({ description: 'Próximo MPG' })
  @IsOptional()
  @IsString()
  proximo_mpg?: string;
  @ApiPropertyOptional({ description: 'Horas faltantes', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_faltantes?: number;
  @ApiPropertyOptional({ description: 'Días faltantes', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  dias_faltantes?: number;
  @ApiPropertyOptional({ description: 'Fecha próxima (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_proxima?: string;
  @ApiPropertyOptional({ description: 'Nota' })
  @IsOptional()
  @IsString()
  nota?: string;
}

export class ReporteCombustibleDto {
  @ApiProperty({ description: 'Tanque' })
  @IsString()
  @IsNotEmpty()
  tanque: string;
  @ApiPropertyOptional({ description: 'Tipo de lectura' })
  @IsOptional()
  @IsString()
  tipo_lectura?: string;
  @ApiPropertyOptional({ description: 'Fecha y hora de lectura (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_lectura?: string;
  @ApiPropertyOptional({ description: 'Medida en cm', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  medida_cm?: number;
  @ApiPropertyOptional({ description: 'Medida en ft', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  medida_ft?: number;
  @ApiPropertyOptional({ description: 'Medida en pulgadas', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  medida_in?: number;
  @ApiPropertyOptional({ description: 'Galones', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  galones?: number;
  @ApiPropertyOptional({ description: 'Stock anterior', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  stock_anterior?: number;
  @ApiPropertyOptional({ description: 'Stock actual', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  stock_actual?: number;
  @ApiPropertyOptional({ description: 'Stock mínimo', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  stock_minimo?: number;
  @ApiPropertyOptional({ description: 'Stock máximo', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  stock_maximo?: number;
  @ApiPropertyOptional({ description: 'Consumo en galones', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  consumo_galones?: number;
  @ApiPropertyOptional({ description: 'Guía de remisión' })
  @IsOptional()
  @IsString()
  guia_remision?: string;
  @ApiPropertyOptional({ description: 'Observación' })
  @IsOptional()
  @IsString()
  observacion?: string;
}

export class ControlComponenteDto {
  @ApiProperty({ description: 'Código del equipo' })
  @IsString()
  @IsNotEmpty()
  equipo_codigo: string;
  @ApiProperty({ description: 'Tipo de componente' })
  @IsString()
  @IsNotEmpty()
  tipo_componente: string;
  @ApiPropertyOptional({ description: 'ID del equipo', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  equipo_id?: string;
  @ApiPropertyOptional({ description: 'Posición o banco' })
  @IsOptional()
  @IsString()
  posicion?: string;
  @ApiPropertyOptional({ description: 'Serie del componente' })
  @IsOptional()
  @IsString()
  serie?: string;
  @ApiPropertyOptional({ description: 'Estado del componente' })
  @IsOptional()
  @IsString()
  estado?: string;
  @ApiPropertyOptional({ description: 'Fecha de instalación (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_instalacion?: string;
  @ApiPropertyOptional({ description: 'Fecha de retiro (ISO 8601)' })
  @IsOptional()
  @IsDateString()
  fecha_retiro?: string;
  @ApiPropertyOptional({ description: 'Horómetro instalación', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_instalacion?: number;
  @ApiPropertyOptional({ description: 'Horómetro retiro', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horometro_retiro?: number;
  @ApiPropertyOptional({ description: 'Horas de uso', type: Number })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  horas_uso?: number;
  @ApiPropertyOptional({ description: 'Motivo del cambio o daño' })
  @IsOptional()
  @IsString()
  motivo?: string;
  @ApiPropertyOptional({ description: 'Responsable' })
  @IsOptional()
  @IsString()
  responsable?: string;
  @ApiPropertyOptional({ description: 'Documento origen' })
  @IsOptional()
  @IsString()
  documento_origen?: string;
  @ApiPropertyOptional({ description: 'Metadatos del componente' })
  @IsOptional()
  @IsObject()
  meta?: Record<string, unknown>;
}

export class CreateReporteOperacionDiariaDto {
  @ApiProperty({ description: 'Código del reporte' })
  @IsString()
  @IsNotEmpty()
  codigo: string;
  @ApiProperty({ description: 'Fecha del reporte (ISO 8601)' })
  @IsDateString()
  fecha_reporte: string;
  @ApiPropertyOptional({ description: 'ID de la sucursal asociada', format: 'uuid' })
  @IsOptional()
  @IsUUID()
  sucursal_id?: string;
  @ApiPropertyOptional({ description: 'Locación' })
  @IsOptional()
  @IsString()
  locacion?: string;
  @ApiPropertyOptional({ description: 'Turno' })
  @IsOptional()
  @IsString()
  turno?: string;
  @ApiPropertyOptional({ description: 'Documento origen' })
  @IsOptional()
  @IsString()
  documento_origen?: string;
  @ApiPropertyOptional({ description: 'Resumen' })
  @IsOptional()
  @IsString()
  resumen?: string;
  @ApiPropertyOptional({ description: 'Payload auxiliar' })
  @IsOptional()
  @IsObject()
  payload_json?: Record<string, unknown>;
  @ApiPropertyOptional({ description: 'Detalle por unidad', type: [ReporteOperacionDiariaUnidadDto] })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => ReporteOperacionDiariaUnidadDto)
  unidades?: ReporteOperacionDiariaUnidadDto[];
  @ApiPropertyOptional({ description: 'Lecturas de combustible', type: [ReporteCombustibleDto] })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => ReporteCombustibleDto)
  combustibles?: ReporteCombustibleDto[];
  @ApiPropertyOptional({ description: 'Control de componentes', type: [ControlComponenteDto] })
  @IsOptional()
  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => ControlComponenteDto)
  componentes?: ControlComponenteDto[];
}

export class UpdateReporteOperacionDiariaDto extends CreateReporteOperacionDiariaDto {}

export class EventoProcesoQueryDto {
  @ApiPropertyOptional({ description: 'Tipo de proceso' })
  @IsOptional()
  @IsString()
  tipo_proceso?: string;
  @ApiPropertyOptional({ description: 'Límite de resultados', type: Number, minimum: 1 })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  limit?: number;
}

export class IntelligencePeriodQueryDto {
  @ApiPropertyOptional({ description: 'Año a consultar', type: Number, minimum: 2000 })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(2000)
  year?: number;

  @ApiPropertyOptional({ description: 'Mes a consultar (1-12)', type: Number, minimum: 1, maximum: 12 })
  @IsOptional()
  @Type(() => Number)
  @IsNumber()
  @Min(1)
  @Max(12)
  month?: number;
}
export class SystemReportsQueryDto {
  @ApiPropertyOptional({
    description: 'Fecha inicial del rango de consulta (YYYY-MM-DD)',
  })
  @IsOptional()
  @IsDateString()
  from?: string;

  @ApiPropertyOptional({
    description: 'Fecha final del rango de consulta (YYYY-MM-DD)',
  })
  @IsOptional()
  @IsDateString()
  to?: string;

  @ApiPropertyOptional({
    description: 'Bodega a filtrar',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  bodega_id?: string;

  @ApiPropertyOptional({
    description: 'Equipo a filtrar',
    format: 'uuid',
  })
  @IsOptional()
  @IsUUID()
  equipment_id?: string;

  @ApiPropertyOptional({
    description:
      'Agrupación sugerida del reporte: OT, BODEGA, EQUIPO, RESPONSABLE, MATERIAL o MES',
  })
  @IsOptional()
  @IsString()
  group_by?: string;
}

export class DailyOperationsReportQueryDto {
  @ApiPropertyOptional({
    description: 'Fecha puntual a consultar para el reporte diario (YYYY-MM-DD)',
  })
  @IsOptional()
  @IsDateString()
  fecha?: string;

  @ApiPropertyOptional({
    description: 'Fecha inicial del rango a consultar (YYYY-MM-DD)',
  })
  @IsOptional()
  @IsDateString()
  from?: string;

  @ApiPropertyOptional({
    description: 'Fecha final del rango a consultar (YYYY-MM-DD)',
  })
  @IsOptional()
  @IsDateString()
  to?: string;
}
