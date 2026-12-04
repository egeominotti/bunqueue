import type { DocIsoSpec } from '../../components/diagrams/isoTypes';
import { GET_STARTED_ISO } from './getStarted';
import { CORE_GUIDES_ISO } from './coreGuides';
import { WORKFLOWS_ISO } from './workflows';
import { SDKS_RECIPES_ISO } from './sdksRecipes';
import { PG_MULTIBROKER_ISO } from './pgMultibroker';
import { REFERENCE_HTTP_ISO } from './referenceHttp';
import { REFERENCE_TCP_ISO } from './referenceTcp';
import { REFERENCE_BENCH_ISO } from './referenceBench';
import { REFERENCE_ARCH_ISO } from './referenceArch';

export const DOC_ISO_DIAGRAMS = {
  ...GET_STARTED_ISO,
  ...CORE_GUIDES_ISO,
  ...WORKFLOWS_ISO,
  ...SDKS_RECIPES_ISO,
  ...PG_MULTIBROKER_ISO,
  ...REFERENCE_HTTP_ISO,
  ...REFERENCE_TCP_ISO,
  ...REFERENCE_BENCH_ISO,
  ...REFERENCE_ARCH_ISO,
} as const satisfies Record<string, DocIsoSpec>;

export type DocIsoId = keyof typeof DOC_ISO_DIAGRAMS;
