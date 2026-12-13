import { existsSync, realpathSync } from 'node:fs';
import { dirname, relative, resolve } from 'node:path';
import ts from 'typescript';

export type SurfaceKind = 'method' | 'static-method' | 'function' | 'error-class' | 'value';

export interface DiscoveredEntry {
  key: string;
  surface: string;
  member?: string;
  kind: SurfaceKind;
  sourceFile: string;
}

function normalizePath(filePath: string): string {
  return filePath.replaceAll('\\', '/');
}

function compareKeys(left: string, right: string): number {
  if (left < right) return -1;
  if (left > right) return 1;
  return 0;
}

function hasModifier(declaration: ts.Declaration, kind: ts.SyntaxKind): boolean {
  if (!ts.canHaveModifiers(declaration)) return false;
  const modifiers = ts.getModifiers(declaration) ?? [];
  return modifiers.some((modifier) => modifier.kind === kind);
}

function isPublicDeclaration(declaration: ts.Declaration): boolean {
  return (
    !hasModifier(declaration, ts.SyntaxKind.PrivateKeyword) &&
    !hasModifier(declaration, ts.SyntaxKind.ProtectedKeyword)
  );
}

function isTypeOnlyExport(exported: ts.Symbol): boolean {
  const declarations = exported.declarations ?? [];
  if (declarations.length === 0) return false;
  return declarations.every((decl) => {
    if (ts.isExportSpecifier(decl)) {
      return decl.isTypeOnly || decl.parent.parent.isTypeOnly;
    }
    if (ts.isExportDeclaration(decl)) {
      return decl.isTypeOnly;
    }
    return false;
  });
}

function extendsError(
  checker: ts.TypeChecker,
  type: ts.Type,
  visited = new Set<ts.Type>()
): boolean {
  if (visited.has(type)) return false;
  visited.add(type);
  const symbolName = type.getSymbol()?.name;
  if (symbolName === 'Error') return true;
  if (!type.isClassOrInterface()) return false;
  for (const baseType of checker.getBaseTypes(type)) {
    if (extendsError(checker, baseType, visited)) return true;
  }
  return false;
}

function isErrorClass(name: string, symbol: ts.Symbol, checker: ts.TypeChecker): boolean {
  if (name.endsWith('Error')) return true;
  return extendsError(checker, checker.getDeclaredTypeOfSymbol(symbol));
}

function isSkippableMemberName(name: string): boolean {
  return name.startsWith('#') || name.startsWith('__@');
}

function collectCallableMembers(
  checker: ts.TypeChecker,
  surface: string,
  containerType: ts.Type,
  kind: 'method' | 'static-method',
  isPackageDeclaration: (decl: ts.Declaration) => boolean,
  toSourceFile: (decl: ts.Declaration) => string,
  out: Map<string, DiscoveredEntry>
): void {
  for (const prop of checker.getPropertiesOfType(containerType)) {
    if (kind === 'static-method' && prop.name === 'prototype') continue;
    if (isSkippableMemberName(prop.name)) continue;

    const pkgDecls = (prop.declarations ?? []).filter((decl) => {
      if (!isPackageDeclaration(decl)) return false;
      if (kind === 'static-method' && !hasModifier(decl, ts.SyntaxKind.StaticKeyword)) return false;
      return true;
    });
    const publicDecl = pkgDecls.find(isPublicDeclaration);
    if (!publicDecl) continue;

    const propType = checker.getTypeOfSymbolAtLocation(prop, publicDecl);
    if (checker.getSignaturesOfType(propType, ts.SignatureKind.Call).length === 0) continue;

    const key = `${surface}.${prop.name}`;
    if (!out.has(key)) {
      out.set(key, {
        key,
        surface,
        member: prop.name,
        kind,
        sourceFile: toSourceFile(publicDecl),
      });
    }
  }
}

export function discoverSdkSurface(declarationEntryPath: string): DiscoveredEntry[] {
  const resolved = resolve(declarationEntryPath);
  if (!existsSync(resolved)) {
    throw new Error(`SDK declaration entry not found: ${resolved}`);
  }
  const entryPath = realpathSync(resolved);
  const distDir = dirname(entryPath);
  const normalizedEntry = normalizePath(entryPath);
  const typesRoot = `${normalizePath(resolve(distDir, 'types'))}/`;

  const isPackageDeclaration = (decl: ts.Declaration): boolean => {
    const fileName = normalizePath(decl.getSourceFile().fileName);
    return fileName === normalizedEntry || fileName.startsWith(typesRoot);
  };
  const toSourceFile = (decl: ts.Declaration): string =>
    normalizePath(relative(distDir, decl.getSourceFile().fileName));

  const program = ts.createProgram([entryPath], {
    target: ts.ScriptTarget.ESNext,
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    skipLibCheck: true,
    strict: true,
  });
  const checker = program.getTypeChecker();
  const sourceFile = program.getSourceFile(entryPath);
  if (!sourceFile) {
    throw new Error(`Unable to load declaration source file: ${entryPath}`);
  }
  const moduleSymbol = checker.getSymbolAtLocation(sourceFile);
  if (!moduleSymbol) {
    throw new Error(`Unable to resolve module symbol: ${entryPath}`);
  }

  const discovered = new Map<string, DiscoveredEntry>();

  for (const exported of checker.getExportsOfModule(moduleSymbol)) {
    const name = exported.name;
    const symbol =
      exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported;
    const declarations = symbol.declarations ?? [];
    const isJobInterface =
      name === 'Job' &&
      !declarations.some(ts.isClassDeclaration) &&
      declarations.some(ts.isInterfaceDeclaration);

    if (isTypeOnlyExport(exported) && !isJobInterface) continue;
    if ((symbol.flags & ts.SymbolFlags.Value) === 0 && !isJobInterface) continue;

    if (isJobInterface) {
      collectCallableMembers(
        checker,
        name,
        checker.getDeclaredTypeOfSymbol(symbol),
        'method',
        isPackageDeclaration,
        toSourceFile,
        discovered
      );
      continue;
    }

    const classDecl = declarations.find(ts.isClassDeclaration);
    if (classDecl) {
      if (isErrorClass(name, symbol, checker)) {
        discovered.set(name, {
          key: name,
          surface: name,
          kind: 'error-class',
          sourceFile: toSourceFile(classDecl),
        });
        continue;
      }

      const beforeSize = discovered.size;
      collectCallableMembers(
        checker,
        name,
        checker.getDeclaredTypeOfSymbol(symbol),
        'method',
        isPackageDeclaration,
        toSourceFile,
        discovered
      );
      collectCallableMembers(
        checker,
        name,
        checker.getTypeOfSymbolAtLocation(symbol, classDecl),
        'static-method',
        isPackageDeclaration,
        toSourceFile,
        discovered
      );
      if (discovered.size === beforeSize) {
        discovered.set(name, {
          key: name,
          surface: name,
          kind: 'value',
          sourceFile: toSourceFile(classDecl),
        });
      }
      continue;
    }

    const valueDecl =
      declarations.find(isPackageDeclaration) ?? symbol.valueDeclaration ?? declarations[0];
    if (!valueDecl) continue;

    const valueType = checker.getTypeOfSymbolAtLocation(symbol, valueDecl);
    const isCallable = checker.getSignaturesOfType(valueType, ts.SignatureKind.Call).length > 0;
    discovered.set(name, {
      key: name,
      surface: name,
      kind: isCallable ? 'function' : 'value',
      sourceFile: toSourceFile(valueDecl),
    });
  }

  if (discovered.size === 0) {
    throw new Error(`No public SDK surface entries discovered from: ${entryPath}`);
  }

  return [...discovered.values()].sort((left, right) => compareKeys(left.key, right.key));
}
