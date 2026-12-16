<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

class Auth {
	private array $sessions = array();

	final protected function __construct(protected readonly string $scheme,#[\SensitiveParameter] protected readonly string | \Closure | null $username = null,#[\SensitiveParameter] protected readonly string | \Closure | null $password = null,protected readonly ? \Closure $challenger = null,public readonly bool $proxy = false){
	}
	public static function basic(string $username,#[\SensitiveParameter] string $password,bool $proxy = false) : static {
		if(str_contains($username,chr(58))){
			throw new \InvalidArgumentException('The username of basic authentication can not contain a colon');
		}
		return new static('basic',$username,$password,null,$proxy);
	}
	public static function bearer(#[\SensitiveParameter] string | \Closure $token,bool $proxy = false) : static {
		return new static('bearer',null,$token,null,$proxy);
	}
	public static function digest(string $username,#[\SensitiveParameter] string $password,bool $proxy = false) : static {
		return new static('digest',$username,$password,null,$proxy);
	}
	public static function custom(\Closure $apply,? \Closure $challenge = null) : static {
		return new static('custom',$apply,null,$challenge);
	}
	public function getScheme() : string {
		return $this->scheme;
	}
	public function apply(Request $request) : void {
		$header = $this->proxy ? 'proxy-authorization' : 'authorization';
		switch($this->scheme){
			case 'basic':
				$request->setHeader($header,'Basic '.base64_encode($this->username.chr(58).$this->password));
				break;
			case 'bearer':
				$request->setHeader($header,'Bearer '.($this->password instanceof \Closure ? call_user_func($this->password,$request) : $this->password));
				break;
			case 'digest':
				$session = $this->sessions[$request->getUri()->getOrigin()] ?? null;
				is_null($session) || $request->setHeader($header,$this->sign($request,$session));
				break;
			case 'custom':
				call_user_func($this->username,$request);
				break;
		}
	}
	public function challenge(Request $request,Response $response) : bool {
		if($this->scheme === 'custom'){
			return is_null($this->challenger) === false and call_user_func($this->challenger,$request,$response) === true;
		} else if($this->scheme === 'bearer'){
			if($this->password instanceof \Closure and $request->getAttribute('auth.refreshed') !== true){
				$request->setAttribute('auth.refreshed',true);
				$request->setHeader($this->proxy ? 'proxy-authorization' : 'authorization','Bearer '.call_user_func($this->password,$request,$response));
				return true;
			}
			return false;
		} else if($this->scheme !== 'digest'){
			return false;
		}
		$origin = $request->getUri()->getOrigin();
		$best = null;
		foreach($response->getHeaders()->all($this->proxy ? 'proxy-authenticate' : 'www-authenticate') as $line){
			foreach(preg_split('/,\s*(?=Digest\s)/i',$line) as $offer){
				if(preg_match('/^\s*Digest\s+(.*)$/is',$offer,$match) !== 1){
					continue;
				}
				$parameters = Headers::parameters($match[1]);
				if(isset($parameters[0])){
					$parameters[$parameters[0]] = strval(null);
				}
				$algorithm = strtoupper($parameters['algorithm'] ?? 'MD5');
				$rank = array_search(preg_replace('/-SESS$/',strval(null),$algorithm),array('MD5','SHA-256','SHA-512-256'),true);
				if($rank === false or empty($parameters['nonce']) or isset($parameters['realm']) === false){
					continue;
				}
				$qop = array_map('trim',explode(chr(44),strtolower($parameters['qop'] ?? strval(null))));
				if(isset($parameters['qop']) and in_array('auth',$qop,true) === false and (in_array('auth-int',$qop,true) === false or $request->getBody()->isBuffered() === false)){
					continue;
				}
				if(is_null($best) or $rank > $best[0]){
					$best = array($rank,array('family'=>$algorithm) + $parameters + array('algorithm'=>'MD5'));
				}
			}
		}
		if(is_null($best)){
			return false;
		}
		$stale = strtolower($best[1]['stale'] ?? strval(null)) === 'true';
		if($request->getAttribute('auth.attempted') === true and $stale === false){
			unset($this->sessions[$origin]);
			return false;
		}
		$request->setAttribute('auth.attempted',$stale === false);
		$this->sessions[$origin] = $best[1] + array('count'=>0);
		if(count($this->sessions) > 256){
			array_shift($this->sessions);
		}
		$request->setHeader($this->proxy ? 'proxy-authorization' : 'authorization',$this->sign($request,$this->sessions[$origin]));
		return true;
	}
	private function sign(Request $request,array & $session) : string {
		$origin = $request->getUri()->getOrigin();
		$name = preg_replace('/-SESS$/',strval(null),$session['family']);
		$hash = static fn(string $data) : string => hash(array('MD5'=>'md5','SHA-256'=>'sha256','SHA-512-256'=>'sha512/256')[$name],$data);
		$count = sprintf('%08x',++$this->sessions[$origin]['count']);
		$cnonce = bin2hex(random_bytes(8));
		$uri = $request->getUri()->getTarget();
		$first = $hash($this->username.chr(58).$session['realm'].chr(58).$this->password);
		if(str_ends_with($session['family'],'-SESS')){
			$first = $hash($first.chr(58).$session['nonce'].chr(58).$cnonce);
		}
		$offered = isset($session['qop']) ? array_map('trim',explode(chr(44),strtolower($session['qop']))) : array();
		$qop = in_array('auth',$offered,true) ? 'auth' : (in_array('auth-int',$offered,true) ? 'auth-int' : null);
		$second = $hash($request->getMethod().chr(58).$uri.($qop === 'auth-int' ? chr(58).$hash($request->getBody()->buffer()) : strval(null)));
		$result = is_null($qop) ? $hash($first.chr(58).$session['nonce'].chr(58).$second) : $hash(implode(chr(58),array($first,$session['nonce'],$count,$cnonce,$qop,$second)));
		$userhash = strtolower($session['userhash'] ?? strval(null)) === 'true';
		$quote = static fn(string $value) : string => chr(34).addcslashes($value,'"\\').chr(34);
		$fields = array('username='.$quote($userhash ? $hash($this->username.chr(58).$session['realm']) : $this->username),'realm='.$quote($session['realm']),'nonce='.$quote($session['nonce']),'uri='.$quote($uri),'algorithm='.$session['algorithm'],'response='.$quote($result));
		if(is_null($qop) === false){
			array_push($fields,'qop='.$qop,'nc='.$count,'cnonce='.$quote($cnonce));
		}
		if(isset($session['opaque'])){
			$fields []= 'opaque='.$quote($session['opaque']);
		}
		if($userhash){
			$fields []= 'userhash=true';
		}
		return 'Digest '.implode(', ',$fields);
	}
}

?>