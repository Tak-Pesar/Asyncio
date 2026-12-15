<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Router {
	private array $routes = array();
	private array $exact = array();
	private array $middleware = array();
	private array $stack = array();
	private string $prefix = '';
	private ? \Closure $fallback = null;

	public function add(string | array $methods,string $pattern,callable $handler,callable ...$middleware) : self {
		$pattern = $this->prefix.(str_starts_with($pattern,'/') ? $pattern : '/'.$pattern);
		$pattern = (strlen($pattern) > 1 and $this->prefix !== strval(null) and str_ends_with($pattern,'/')) ? rtrim($pattern,'/') : $pattern;
		$methods = array_fill_keys(array_map(strtoupper(...),(array) $methods),true);
		$route = array('methods'=>$methods,'pattern'=>$pattern,'handler'=>$handler,'middleware'=>array_merge($this->stack,$middleware),'regex'=>null);
		if(str_contains($pattern,chr(123))){
			$regex = preg_replace_callback('/\\\\\{(\w+)(?:\\\\:((?:[^{}]|\{[^{}]*\})+?))?(\\\\\*)?\\\\\}/',static function(array $match) : string {
				if(isset($match[3])){
					return '(?<'.$match[1].'>.*)';
				}
				return '(?<'.$match[1].'>'.(empty($match[2]) ? '[^/]+' : stripslashes($match[2])).')';
			},preg_quote($pattern,chr(35)));
			$route['regex'] = chr(35).chr(94).$regex.chr(36).chr(35);
			if(@preg_match($route['regex'],strval(null)) === false){
				throw new \InvalidArgumentException('Invalid route pattern '.$pattern);
			}
			$this->routes []= $route;
		} else {
			$this->exact[$pattern] []= $route;
		}
		return $this;
	}
	public function get(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('GET',$pattern,$handler,...$middleware);
	}
	public function post(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('POST',$pattern,$handler,...$middleware);
	}
	public function put(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('PUT',$pattern,$handler,...$middleware);
	}
	public function patch(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('PATCH',$pattern,$handler,...$middleware);
	}
	public function delete(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('DELETE',$pattern,$handler,...$middleware);
	}
	public function head(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('HEAD',$pattern,$handler,...$middleware);
	}
	public function options(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add('OPTIONS',$pattern,$handler,...$middleware);
	}
	public function any(string $pattern,callable $handler,callable ...$middleware) : self {
		return $this->add(chr(42),$pattern,$handler,...$middleware);
	}
	public function websocket(string $pattern,callable $handler,array $protocols = array(),? array $origins = null,int $maxMessageSize = 1 << 24,callable ...$middleware) : self {
		return $this->add('GET',$pattern,static fn(Request $request) : Response => WebSocket::upgrade($request,$handler,$protocols,$origins,$maxMessageSize),...$middleware);
	}
	public function files(string $prefix,string $directory,mixed ...$options) : self {
		$files = new StaticFiles($directory,$this->prefix.chr(47).trim($prefix,'/'),...$options);
		return $this->add(array('GET','HEAD'),rtrim($prefix,'/').'/{path*}',$files)->add(array('GET','HEAD'),rtrim($prefix,'/') === strval(null) ? '/' : rtrim($prefix,'/'),$files);
	}
	public function group(string $prefix,callable $define,callable ...$middleware) : self {
		$previous = array($this->prefix,$this->stack);
		$this->prefix .= chr(47).trim($prefix,'/');
		$this->prefix = rtrim($this->prefix,'/');
		$this->stack = array_merge($this->stack,$middleware);
		try {
			$define($this);
		} finally {
			list($this->prefix,$this->stack) = $previous;
		}
		return $this;
	}
	public function use(callable ...$middleware) : self {
		array_push($this->middleware,...$middleware);
		return $this;
	}
	public function fallback(callable $handler) : self {
		$this->fallback = $handler(...);
		return $this;
	}
	public function match(string $method,string $path) : array {
		$allowed = array();
		$pick = static function(array $route,array $parameters) use($method,& $allowed) : ? array {
			if(isset($route['methods'][$method]) or isset($route['methods'][chr(42)]) or ($method === 'HEAD' and isset($route['methods']['GET']))){
				return array($route,$parameters);
			}
			$allowed += $route['methods'];
			return null;
		};
		foreach($this->exact[$path] ?? array() as $route){
			if(is_null($found = $pick($route,array())) === false){
				return $found;
			}
		}
		foreach($this->routes as $route){
			if(preg_match($route['regex'],$path,$match) === 1){
				$parameters = array_map(rawurldecode(...),array_filter($match,is_string(...),ARRAY_FILTER_USE_KEY));
				if(is_null($found = $pick($route,$parameters)) === false){
					return $found;
				}
			}
		}
		return array(null,array_keys($allowed));
	}
	public function handle(Request $request) : mixed {
		list($route,$extra) = $this->match($request->getMethod(),$request->getUri()->path);
		if(is_null($route)){
			$allowed = $extra;
			$terminal = function(Request $request) use($allowed) : mixed {
				if(empty($allowed)){
					return is_null($this->fallback) ? Response::text('Not Found',404) : call_user_func($this->fallback,$request);
				}
				isset(array_flip($allowed)['GET']) and $allowed []= 'HEAD';
				$allowed []= 'OPTIONS';
				$allow = implode(', ',array_unique($allowed));
				return $request->getMethod() === 'OPTIONS' ? Response::empty(204,array('allow'=>$allow)) : Response::text('Method Not Allowed',405,array('allow'=>$allow));
			};
			$stack = $this->middleware;
		} else {
			$request->parameters = $extra;
			$request->setAttribute('route',$route['pattern']);
			$terminal = $route['handler'];
			$stack = array_merge($this->middleware,$route['middleware']);
		}
		foreach(array_reverse($stack) as $middleware){
			$terminal = static fn(Request $request) : mixed => $middleware($request,$terminal);
		}
		return $terminal($request);
	}
	public function getRoutes() : array {
		$routes = array();
		foreach(array_merge(array_merge(...array_values($this->exact)),$this->routes) as $route){
			$routes []= array('methods'=>array_keys($route['methods']),'pattern'=>$route['pattern']);
		}
		return $routes;
	}
	public function __invoke(Request $request) : mixed {
		return $this->handle($request);
	}
}

?>