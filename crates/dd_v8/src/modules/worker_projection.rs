use std::ops::ControlFlow;

use boa_ast::{
    LinearSpan, Module, ModuleItem, StatementListItem,
    declaration::{Binding, Declaration, ExportDeclaration, LexicalDeclaration},
    expression::{
        Expression, Identifier,
        access::{PropertyAccess, PropertyAccessField},
        literal::PropertyDefinition,
    },
    property::MethodDefinitionKind,
    statement::Statement,
    visitor::{VisitWith, Visitor},
};
use boa_interner::{Interner, Sym};

use super::MAX_FETCH_PROJECTION_SOURCE_BYTES;

/// Finds an ordinary or async default worker `fetch([request[, env]])` method
/// that either never references its request parameter (or takes 0 parameters)
/// or whose only observation of its request formal is a leading Get of
/// `request.url` (optionally wrapped in `new URL(request.url)`). The span
/// identifies the method's exact source for the install-time callable check.
pub(super) fn projectable_fetch_source(module: &Module, interner: &Interner) -> Option<LinearSpan> {
    let exported = module.items().items().iter().find_map(|item| {
        let ModuleItem::ExportDeclaration(export) = item else {
            return None;
        };
        match export.as_ref() {
            ExportDeclaration::DefaultAssignmentExpression(expression) => Some(expression),
            _ => None,
        }
    })?;
    let Expression::ObjectLiteral(object) = exported.flatten() else {
        return None;
    };
    let [PropertyDefinition::MethodDefinition(method)] = object.properties() else {
        return None;
    };
    let span = method.linear_span();
    // UTF-16 length is a lower bound for the original UTF-8 bytes.
    // Avoid walking method bodies whose source cannot fit the caller's cap.
    if span.end().pos() - span.start().pos() > MAX_FETCH_PROJECTION_SOURCE_BYTES
        || !matches!(
            method.kind(),
            MethodDefinitionKind::Ordinary | MethodDefinitionKind::Async
        )
        || interner
            .resolve_expect(method.name().literal()?.sym())
            .to_string()
            != "fetch"
        || method.contains_direct_eval()
    {
        return None;
    }

    let params = method.parameters().as_ref();
    if params.len() > 2 {
        return None;
    }
    let statements = method.body().statements();
    if params.is_empty() {
        let mut observation = ZeroRequestObservation {
            forbidden_param: None,
        };
        for statement in statements {
            if statement.visit_with(&mut observation).is_break() {
                return None;
            }
        }
        return Some(span);
    }
    let parameter = &params[0];
    if parameter.is_rest_param() || parameter.init().is_some() {
        return None;
    }
    let Binding::Identifier(parameter) = parameter.variable().binding() else {
        return None;
    };
    if let Some(env_param) = params.get(1) {
        if env_param.is_rest_param() || env_param.init().is_some() {
            return None;
        }
        let Binding::Identifier(env_ident) = env_param.variable().binding() else {
            return None;
        };
        if env_ident.sym() == parameter.sym()
            || matches!(env_ident.sym(), Sym::ARGUMENTS | Sym::EVAL)
        {
            return None;
        }
    }

    let leading_expr = statements.first().and_then(|first| match first {
        StatementListItem::Statement(stmt) => match stmt.as_ref() {
            Statement::If(conditional) => Some(conditional.cond()),
            Statement::Return(result) => result.target(),
            Statement::Var(var_decl) => {
                let first_var = var_decl.0.as_ref().first()?;
                if !matches!(first_var.binding(), Binding::Identifier(_)) {
                    return None;
                }
                first_var.init()
            }
            _ => None,
        },
        StatementListItem::Declaration(decl) => match decl.as_ref() {
            Declaration::Lexical(
                LexicalDeclaration::Const(list) | LexicalDeclaration::Let(list),
            ) => {
                let first_var = list.as_ref().first()?;
                if !matches!(first_var.binding(), Binding::Identifier(_)) {
                    return None;
                }
                first_var.init()
            }
            _ => None,
        },
    });
    if let Some((reference, url_ctor_ref)) =
        leading_expr.and_then(|expr| leading_url_receiver(expr, parameter.sym(), interner))
    {
        let mut observation = SoleParameterObservation {
            reference,
            url_ctor_ref,
            seen: false,
        };
        // Visit nested uses and binding declarations as well. A shadowing
        // occurrence declines admission, which keeps the proof independent of
        // scope reconstruction and closure creation.
        for statement in statements {
            if statement.visit_with(&mut observation).is_break() {
                return None;
            }
        }
        return observation.seen.then_some(span);
    }

    let mut zero_obs = ZeroRequestObservation {
        forbidden_param: Some(parameter.sym()),
    };
    for statement in statements {
        if statement.visit_with(&mut zero_obs).is_break() {
            return None;
        }
    }
    Some(span)
}

fn leading_url_receiver<'ast>(
    mut expression: &'ast Expression,
    parameter: Sym,
    interner: &Interner,
) -> Option<(&'ast Identifier, Option<&'ast Identifier>)> {
    // Optionally unwrap a single leading `new URL(<leading_url_receiver>)` where
    // the runtime verifies `globalThis.URL` is the pristine built-in constructor.
    let mut url_ctor_ref = None;
    if let Expression::New(new_expr) = expression.flatten()
        && let Expression::Identifier(ctor) = new_expr.constructor().flatten()
        && interner.resolve_expect(ctor.sym()).to_string() == "URL"
        && let [arg] = new_expr.arguments()
    {
        url_ctor_ref = Some(ctor);
        expression = arg;
    }
    // At each step follow the operand evaluated before arguments or any
    // enclosing member read. A direct call of the URL member would also
    // observe the Request as its receiver.
    let mut is_direct_callee = false;
    loop {
        match expression.flatten() {
            Expression::Call(call) if !is_direct_callee => {
                expression = call.function();
                is_direct_callee = true;
            }
            Expression::PropertyAccess(PropertyAccess::Simple(member)) => {
                let PropertyAccessField::Const(key) = member.field() else {
                    return None;
                };
                if let Expression::Identifier(identifier) = member.target().flatten() {
                    return (!is_direct_callee
                        && identifier.sym() == parameter
                        && interner.resolve_expect(key.sym()).to_string() == "url")
                        .then_some((identifier, url_ctor_ref));
                }
                expression = member.target();
                is_direct_callee = false;
            }
            _ => return None,
        }
    }
}

struct ZeroRequestObservation {
    forbidden_param: Option<Sym>,
}

impl<'ast> Visitor<'ast> for ZeroRequestObservation {
    type BreakTy = ();

    fn visit_identifier(&mut self, node: &'ast Identifier) -> ControlFlow<Self::BreakTy> {
        if matches!(node.sym(), Sym::ARGUMENTS | Sym::EVAL)
            || self.forbidden_param == Some(node.sym())
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn visit_statement(&mut self, statement: &'ast Statement) -> ControlFlow<Self::BreakTy> {
        match statement {
            Statement::Debugger | Statement::With(_) => ControlFlow::Break(()),
            _ => statement.visit_with(self),
        }
    }

    fn visit_expression(&mut self, expression: &'ast Expression) -> ControlFlow<Self::BreakTy> {
        match expression {
            Expression::PropertyAccess(PropertyAccess::Super(_))
            | Expression::SuperCall(_)
            | Expression::NewTarget(_) => ControlFlow::Break(()),
            _ => expression.visit_with(self),
        }
    }
}

struct SoleParameterObservation<'ast> {
    reference: &'ast Identifier,
    url_ctor_ref: Option<&'ast Identifier>,
    seen: bool,
}

impl<'ast> Visitor<'ast> for SoleParameterObservation<'ast> {
    type BreakTy = ();

    fn visit_identifier(&mut self, node: &'ast Identifier) -> ControlFlow<Self::BreakTy> {
        if matches!(node.sym(), Sym::ARGUMENTS | Sym::EVAL) {
            return ControlFlow::Break(());
        }
        if let Some(url_ctor) = self.url_ctor_ref
            && node.sym() == url_ctor.sym()
            && !std::ptr::eq(node, url_ctor)
        {
            return ControlFlow::Break(());
        }
        if node.sym() == self.reference.sym() {
            if self.seen || !std::ptr::eq(node, self.reference) {
                return ControlFlow::Break(());
            }
            self.seen = true;
        }
        ControlFlow::Continue(())
    }

    fn visit_statement(&mut self, statement: &'ast Statement) -> ControlFlow<Self::BreakTy> {
        match statement {
            Statement::Debugger | Statement::With(_) => ControlFlow::Break(()),
            _ => statement.visit_with(self),
        }
    }

    fn visit_expression(&mut self, expression: &'ast Expression) -> ControlFlow<Self::BreakTy> {
        match expression {
            Expression::PropertyAccess(PropertyAccess::Super(_))
            | Expression::SuperCall(_)
            | Expression::NewTarget(_) => ControlFlow::Break(()),
            _ => expression.visit_with(self),
        }
    }
}

#[cfg(test)]
mod tests {
    use boa_ast::scope::Scope;
    use boa_parser::{Parser, Source};

    use super::*;

    fn admitted_source(source: &str) -> Option<String> {
        let mut interner = Interner::new();
        let module = Parser::new(Source::from_bytes(source))
            .parse_module(&Scope::new_global(), &mut interner)
            .unwrap_or_else(|error| panic!("invalid test source {source}: {error}"));
        let span = projectable_fetch_source(&module, &interner)?;
        let units: Vec<_> = source.encode_utf16().collect();
        String::from_utf16(&units[span.start().pos()..span.end().pos()]).ok()
    }

    #[test]
    fn keeps_exact_method_source_and_allows_later_receiver_effects() {
        let method =
            "fetch /* unchanged source */ (r) { if ((r).url.length) return this.x; return 0; }";
        let source = format!("const astral = '🌐';\r\nexport default {{ {method} }};");
        assert_eq!(admitted_source(&source).as_deref(), Some(method));
        for source in [
            "export default { fetch(input) { return input.url; } };",
            "export default { fetch(r) { if (r.url.endsWith('/route')) useThis(this); } };",
            "export default { async fetch(r) { return r.url; } };",
            "export default { fetch(r, env) { return r.url; } };",
            "export default { async fetch(r, env) { const url = new URL(r.url); return env.KV.get(url.pathname); } };",
            "export default { fetch() { return new Response('ok'); } };",
            "export default { async fetch() { return new Response('ok'); } };",
            "export default { async fetch(_req, env) { return env.BACKEND.fetch('http://backend/ping'); } };",
        ] {
            assert!(admitted_source(source).is_some(), "{source}");
        }
    }

    #[test]
    fn declines_before_an_observable_request_can_escape() {
        for source in [
            "export default { fetch() { return arguments[0]; } };",
            "export default { fetch() { return eval('arguments'); } };",
            "export default { fetch(_req, env) { return arguments[0]; } };",
            "export default { fetch(_req, env) { return env.forward(_req); } };",
            "export default { fetch(r) { if (r.url) return r; } };",
            "export default { fetch(r) { if (r.url) return () => r; } };",
            "export default { fetch(r) { if (r.url) return (r) => r.url; } };",
            "export default { fetch(r) { if (r.url) { let r = {}; return r; } } };",
            "export default { fetch(r) { if (r.url) return {r}; } };",
            "export default { fetch(r) { if (r.url) return arguments[0]; } };",
            "export default { fetch(r) { if (r.url) return () => arguments[0]; } };",
            "export default { fetch(r) { if (r.url) return eval('r'); } };",
            "export default { fetch(r) { if (r.url) return super.key; } };",
            "export default { fetch(r) { if (r.url) return new.target; } };",
            "export default { fetch(r) { if (r.url) debugger; } };",
            "export default { fetch(r) { if (r.method) return 1; } };",
            "export default { fetch(r) { if (r['url']) return 1; } };",
            "export default { fetch(r) { if (r.url()) return 1; } };",
            "export default { fetch(r) { if (r.url = 'x') return 1; } };",
            "export default { fetch(r) { if (r.url?.length) return 1; } };",
            "export default { fetch(r) { if (mutate() && r.url) return 1; } };",
            "export default { fetch(r) { return use(mutate(), r.url); } };",
            "export default { fetch(r) { change(); return r.url; } };",
            "export default { ...other, fetch(r) { return r.url; } };",
            "export default { get fetch() { return (r) => r.url; } };",
            "export default { fetch(r, env, ctx) { return r.url; } };",
            "export default { async fetch(r, env) { const url = new URL(r.url); let URL = 1; return url; } };",
            "export default { fetch({url}) { return url; } };",
            "export default { fetch(...r) { return r.url; } };",
            "export default { fetch(r = defaultRequest) { return r.url; } };",
        ] {
            assert!(admitted_source(source).is_none(), "{source}");
        }
        let large_method = format!(
            "export default {{ fetch(r) {{ return r.url; /*{}*/ }} }};",
            " ".repeat(MAX_FETCH_PROJECTION_SOURCE_BYTES)
        );
        assert!(admitted_source(&large_method).is_none());
    }
}
