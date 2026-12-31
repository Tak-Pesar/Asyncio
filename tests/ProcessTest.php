<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Process\Process;

use Tak\Asyncio\Process\Result;

use Tak\Asyncio\Process\WorkerPool;

use Tak\Asyncio\Process\WorkerError;

use Tak\Asyncio\Process\ProcessError;

use Tak\Asyncio\Tests\Tasks\Multiplier;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\map;

use function Tak\Asyncio\async;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Process\run;

use function Tak\Asyncio\Process\start;

use function Tak\Asyncio\Process\shell;

use function Tak\Asyncio\Process\offload;

require_once __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'tasks.php';

function php(string $code,string ...$arguments) : array {
	return array(PHP_BINARY,'-d','display_errors=stderr','-r',$code,'--',...$arguments);
}

function alive(int $pid) : bool {
	if(Suite::WINDOWS){
		return str_contains(strval(shell_exec('tasklist /FI "PID eq '.$pid.'" /NH 2>NUL')),chr(32).$pid.chr(32));
	}
	$stat = @file_get_contents('/proc/'.$pid.'/stat');
	if(is_string($stat)){
		return str_contains(substr($stat,intval(strrpos($stat,chr(41)))),' Z ') === false;
	}
	return function_exists('posix_kill') and is_dir('/proc/self') === false and posix_kill($pid,0);
}

function ticker(? int & $ticks,float $interval = 0.01) : \Closure {
	$ticks = 0;
	$running = true;
	async(static function() use(& $ticks,& $running,$interval) : void {
		for($i = 0;$running and $i < 1000;$i++){
			delay($interval);
			$ticks++;
		}
	});
	return static function() use(& $running) : void {
		$running = false;
	};
}

function workers(mixed ...$options) : WorkerPool {
	$options['bootstrap'] ??= __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'tasks.php';
	$options['output'] ??= static fn(string $line) : null => null;
	$pool = new WorkerPool(...$options);
	Suite::$servers []= $pool;
	return $pool;
}

test('process : runs commands without a shell and collects output , errors and exit codes',function() : void {
	$arguments = array('plain','two words','$HOME ; echo injected','"quoted" \'single\'','*','back\\slash','línea');
	$result = run(php('echo json_encode(array_slice($argv,1)); fwrite(STDERR,"warned"); exit(3);',...$arguments));
	truthy($result instanceof Result);
	same($arguments,$result->json());
	same(array(3,null,'warned',false),array($result->code,$result->signal,$result->stderr,$result->isSuccessful()));
	truthy($result->duration > 0 and $result->duration < 5);
	$error = throws(ProcessError::class,fn() : Result => run(php('fwrite(STDERR,"broken pipe of sorts"); exit(2);'),check : true),'exited with the code 2 : broken pipe of sorts');
	same(array(2,'broken pipe of sorts'),array($error->getCode(),$error->result->stderr));
	same('ok',run(php('echo "ok";'),check : true)->stdout);
	same('HELLO',run(php('echo strtoupper(stream_get_contents(STDIN));'),input : 'hello')->stdout);
	same('a-b-c',run(php('echo stream_get_contents(STDIN);'),input : (static function() : \Generator {
		yield 'a-';
		delay(0.01);
		yield 'b-';
		yield 'c';
	})())->stdout);
	same(strval(null),run(php('echo stream_get_contents(STDIN);'))->stdout);
	$large = run(php('$data = stream_get_contents(STDIN); echo strlen($data),chr(10),strrev($data);'),input : str_repeat('0123456789',300000));
	same(3000000 + 8,strlen($large->stdout));
	truthy(str_starts_with($large->stdout,'3000000'.chr(10).'9876543210') and str_ends_with($large->stdout,'9876543210'));
	same(array('one','two','three'),run(php('echo "one\r\ntwo\nthree\n";'))->lines());
	same("out\nerr\n",run(php('echo "out\n"; fwrite(STDERR,"err\n");'),merge : true)->stdout);
	$directory = realpath(sys_get_temp_dir());
	same($directory,run(php('echo getcwd();'),cwd : $directory)->stdout);
	same('value|'.intval(getenv('PATH') !== false),run(php('echo getenv("ASYNCIO_SAMPLE"),"|",intval(getenv("PATH") !== false);'),env : array('ASYNCIO_SAMPLE'=>'value'))->stdout);
	same('value|1',run(php('echo getenv("ASYNCIO_SAMPLE"),"|",count(getenv());'),env : array('ASYNCIO_SAMPLE'=>'value'),inherit : false)->stdout);
	$file = tempnam(sys_get_temp_dir(),'asyncio-process-');
	same(strval(null),run(php('echo "to the file"; fwrite(STDERR,"hidden");'),stdout : $file,stderr : 'null')->stdout);
	same('to the file',file_get_contents($file));
	file_put_contents($file,'from the file');
	same('from the file',run(php('echo stream_get_contents(STDIN);'),stdin : $file)->stdout);
	unlink($file);
	throws(ProcessError::class,fn() : Result => run(array('asyncio-missing-binary','x')),'was not found');
	throws(ProcessError::class,fn() : Result => run(array()),'empty');
	throws(ProcessError::class,fn() : Result => run(array(PHP_BINARY,"a\0b")),'NUL');
	throws(ProcessError::class,fn() : Result => run(php('echo 1;'),cwd : __DIR__.'/missing-directory'),'does not exist');
	throws(ProcessError::class,fn() : Result => run(php('echo str_repeat("x",200000); sleep(30);'),limit : 1000),'more than 1000 bytes');
	same(PHP_BINARY,Process::find(PHP_BINARY));
	same(null,Process::find('asyncio-missing-binary'));
	if(DIRECTORY_SEPARATOR === chr(47)){
		truthy(str_ends_with(strval(Process::find('sh')),'/sh'));
		$process = shell('printf "%s" "$ASYNCIO_SAMPLE" | tr a-z A-Z ; exit 7',env : array('ASYNCIO_SAMPLE'=>'piped'));
		same(array('PIPED',7),array($process->getStdout()->readAll(),$process->wait()));
	} else {
		truthy(str_ends_with(strtolower(strval(Process::find('cmd'))),'cmd.exe'));
		$process = shell('echo %ASYNCIO_SAMPLE%| findstr piped& exit 7',env : array('ASYNCIO_SAMPLE'=>'piped'));
		same(array('piped',7),array(trim($process->getStdout()->readAll()),$process->wait()));
		same('3',run(array(PHP_BINARY,'-r','"echo 1 + 2;"'),verbatim : true)->stdout);
	}
});

test('process : reads the output through temporary files without losing the last bytes',function() : void {
	$before = glob(sys_get_temp_dir().DIRECTORY_SEPARATOR.'aio*');
	same('outerr',run(php('echo "out";fwrite(STDERR,"err");'),merge : true,files : true)->stdout);
	$outputs = map(range(1,12),static function(int $number) : string {
		$result = run(php('usleep(5000);echo $argv[1] * 3;fwrite(STDERR,"e".$argv[1]);',strval($number)),files : true);
		return $result->stdout.$result->stderr;
	},6);
	same(array_map(static fn(int $number) : string => strval($number * 3).'e'.$number,range(1,12)),$outputs);
	$process = start(php('while(($line = fgets(STDIN)) !== false){ echo strrev(trim($line)),PHP_EOL; } fwrite(STDERR,"closing"); exit(4);'),files : true);
	foreach(array('abc'=>'cba','hello world'=>'dlrow olleh') as $line => $expected){
		$process->getStdin()->write($line.PHP_EOL);
		same($expected,$process->getStdout()->readLine());
	}
	throws(TimeoutError::class,fn() : ? string => $process->getStdout()->read(null,0.05));
	$process->getStdin()->close();
	same(4,$process->wait());
	same(array(null,'closing',null,true),array($process->getStdout()->read(),$process->getStderr()->readAll(),$process->getStderr()->read(),$process->getStderr()->isEnded()));
	$large = run(php('echo str_repeat("x",3000000);fwrite(STDERR,str_repeat("y",70000));'),files : true);
	same(array(3000000,70000),array(strlen($large->stdout),strlen($large->stderr)));
	$killed = start(php('echo "partial";sleep(30);'),files : true);
	same('partial',$killed->getStdout()->read(null,5));
	$killed->kill();
	same(array(null,false),array($killed->getStdout()->read(null,5),$killed->wait() === 0));
	unset($process,$killed);
	same($before,glob(sys_get_temp_dir().DIRECTORY_SEPARATOR.'aio*'),'The temporary files are removed');
});

test('process : streams stdin and stdout incrementally without blocking the loop',function() : void {
	$stop = ticker($ticks);
	$process = start(php('while(($line = fgets(STDIN)) !== false){ usleep(60000); echo strrev(trim($line)).PHP_EOL; } fwrite(STDERR,"closing"); exit(4);'));
	truthy($process->getPid() > 0 and $process->isRunning() and alive($process->getPid()));
	same(PHP_BINARY,$process->getCommand()[0]);
	foreach(array('abc'=>'cba','hello world'=>'dlrow olleh','x'=>'x') as $line => $expected){
		$process->getStdin()->write($line.PHP_EOL);
		same($expected,$process->getStdout()->readLine());
	}
	truthy($ticks >= 8,'The loop kept running during the exchange , ticks '.$ticks);
	throws(TimeoutError::class,fn() : ? string => $process->getStdout()->read(null,0.05));
	throws(TimeoutError::class,fn() : int => $process->wait(0.05));
	truthy($process->isRunning());
	$process->getStdin()->write('late'.PHP_EOL);
	same('etal'.PHP_EOL,$process->getStdout()->read());
	$process->getStdin()->close();
	same(4,$process->wait());
	same(array(4,null,false),array($process->getExitCode(),$process->getSignal(),$process->isRunning()));
	same(array(null,'closing',null),array($process->getStdout()->read(),$process->getStderr()->readAll(),$process->getStderr()->read()));
	throws(ClosedError::class,fn() : int => $process->getStdin()->write('x'));
	$stats = $process->getStats();
	same(array(false,4,19 + 4 * strlen(PHP_EOL),19 + 4 * strlen(PHP_EOL),7),array($stats['running'],$stats['code'],$stats['stdin'],$stats['stdout'],$stats['stderr']));
	truthy($process->getDuration() > 0.2);
	$stop();
	$process = start(php('echo "head"; echo str_repeat("x",70000),"\nlast line"; usleep(50000); echo "tail";'));
	same('head',$process->getStdout()->readExactly(4));
	same(array(70000,'last linetail'),array(strlen(strval($process->getStdout()->readLine())),$process->getStdout()->readAll()));
	same(0,$process->wait());
	$process = start(php('foreach(range(1,5) as $i){ echo "line ",$i,PHP_EOL; usleep(5000); }'));
	same(array('line 1','line 2','line 3','line 4','line 5'),iterator_to_array($process->getStdout()->lines(),false));
	$process = start(php('echo "partial";'));
	throws(ClosedError::class,fn() : string => $process->getStdout()->readExactly(100),'ended after 7 of 100 bytes');
	$process = start(php('echo str_repeat("y",5000);'));
	throws(ProcessError::class,fn() : ? string => $process->getStdout()->readLine(1000),'longer than 1000 bytes');
	$process = start(php('usleep(300000); echo strlen(stream_get_contents(STDIN));'));
	$started = microtime(true);
	$size = Suite::WINDOWS ? 1 << 24 : 1 << 20;
	$process->getStdin()->write(str_repeat('z',$size));
	truthy(microtime(true) - $started > 0.2,'The writer waited for the reader');
	$process->getStdin()->end();
	same(strval($size),$process->getStdout()->readAll());
	$process = start(php('fclose(STDIN); usleep(400000);'));
	throws(ClosedError::class,function() use($process) : void {
		for($i = 0;$i < 64;$i++){
			$process->getStdin()->write(str_repeat('w',1 << 16),2);
		}
	});
	same(0,$process->wait());
});

test('process : the standard streams of a script write every prompt once',function() : void {
	DIRECTORY_SEPARATOR === chr(47) || skip('Pipes can not be watched on this platform');
	$command = array(PHP_BINARY,'-d','display_errors=stderr');
	if(Loop::name() === 'Swoole' and run(php('echo intval(extension_loaded("swoole"));'))->stdout !== '1'){
		array_push($command,'-d','extension='.(getenv('ASYNCIO_SWOOLE') ?: 'swoole'));
	}
	array_push($command,__DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'prompt.php',Loop::name());
	$result = run($command,input : 'abc'.PHP_EOL,sockets : false);
	same(array(0,strval(null),'first : second : third : cba'.PHP_EOL),array($result->code,$result->stderr,$result->stdout));
});

test('process : terminates , signals , times out and cancels processes',function() : void {
	DIRECTORY_SEPARATOR === chr(47) || skip('Signals are not available on this platform');
	$process = start(array('sleep','30'));
	$started = microtime(true);
	same(array(143,Process::SIGTERM),array($process->terminate(2),$process->getSignal()));
	truthy(microtime(true) - $started < 1 and $process->isRunning() === false and alive($process->getPid()) === false);
	same(false,$process->signal(Process::SIGTERM));
	if(extension_loaded('pcntl')){
		$process = start(php('pcntl_async_signals(true); pcntl_signal(SIGTERM,function() : void { echo "bye"; exit(5); }); pcntl_signal(SIGUSR1,function() : void { echo "usr1\n"; }); echo "ready\n"; while(true){ usleep(5000); }'));
		same('ready',$process->getStdout()->readLine());
		truthy($process->signal(Process::SIGUSR1));
		same('usr1',$process->getStdout()->readLine());
		same(array(5,null,'bye'),array($process->terminate(2),$process->getSignal(),$process->getStdout()->readAll()));
		$process = start(php('pcntl_signal(SIGTERM,SIG_IGN); echo "ready\n"; while(true){ usleep(5000); }'));
		same('ready',$process->getStdout()->readLine());
		$started = microtime(true);
		same(array(137,Process::SIGKILL),array($process->terminate(0.25),$process->getSignal()));
		truthy(microtime(true) - $started >= 0.2 and microtime(true) - $started < 2);
	}
	$process = start(array('sleep','30'));
	$process->kill();
	same(137,$process->wait());
	$started = microtime(true);
	throws(TimeoutError::class,fn() : Result => run(array('sleep','30'),timeout : 0.2,grace : 0.5),'did not finish within 0.2 seconds');
	truthy(microtime(true) - $started < 1.5);
	$process = start(array('sleep','30'),timeout : 0.15);
	throws(TimeoutError::class,fn() : int => $process->wait());
	same(array(false,Process::SIGTERM),array($process->isRunning(),$process->getSignal()));
	$cancellation = new DeferredCancellation();
	$process = start(array('sleep','30'),cancellation : $cancellation);
	Loop::delay(0.1,static fn() : null => $cancellation->cancel());
	throws(CancelledError::class,fn() : int => $process->wait(),'cancelled');
	same(false,alive($process->getPid()));
	$cancelled = new DeferredCancellation();
	$cancelled->cancel();
	throws(CancelledError::class,fn() : Process => start(array('sleep','30'),cancellation : $cancelled));
	$pid = 0;
	$task = spawn(function() use(& $pid) : int {
		$process = start(array('sleep','30'));
		$pid = $process->getPid();
		return $process->wait();
	});
	delay(0.1);
	truthy($pid > 0 and alive($pid));
	$task->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	unset($task);
	eventually(fn() : bool => alive($pid) === false,2,'A process is stopped when the task that owns it goes away');
	$task = spawn(fn() : Result => run(php('echo getmypid(),PHP_EOL; sleep(30);')));
	delay(0.15);
	$task->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	$process = start(array('sleep','30'));
	$pid = $process->getPid();
	unset($process);
	eventually(fn() : bool => alive($pid) === false,2,'Dropping the process object stops the process');
	if(Process::capabilities()['tree']){
		$process = shell('sleep 30 & echo $! ; wait');
		$child = intval($process->getStdout()->readLine());
		truthy($child > 0 and alive($child) and in_array($child,Process::descendants($process->getPid()),true));
		$process->terminate(1,true);
		eventually(fn() : bool => alive($child) === false,2,'The descendants are signalled with the process');
		$process = shell('sleep 30 & echo $! ; wait',timeout : 0.15,tree : true);
		$child = intval($process->getStdout()->readLine());
		throws(TimeoutError::class,fn() : int => $process->wait());
		eventually(fn() : bool => alive($child) === false,2,'A timeout stops the whole tree');
	}
});

test('process : stops , times out and cancels processes on every platform',function() : void {
	$sleeper = php('echo "ready",PHP_EOL; sleep(30);');
	$process = start($sleeper);
	same('ready',$process->getStdout()->readLine());
	truthy($process->isRunning() and alive($process->getPid()));
	$started = microtime(true);
	$code = $process->terminate(2);
	truthy($code !== 0 and microtime(true) - $started < 5,'The process ended with the code '.$code.' after '.round(microtime(true) - $started,3).' seconds');
	same(array($code,false,false),array($process->getExitCode(),$process->isRunning(),alive($process->getPid())));
	same(array(false,$code),array($process->signal(Process::SIGTERM),$process->wait()));
	$process = start($sleeper);
	$process->kill();
	truthy($process->wait() !== 0 and $process->isRunning() === false);
	$started = microtime(true);
	throws(TimeoutError::class,fn() : Result => run($sleeper,timeout : 0.2,grace : 0.5),'did not finish within 0.2 seconds');
	truthy(microtime(true) - $started < 5);
	$process = start($sleeper,timeout : 0.15);
	throws(TimeoutError::class,fn() : int => $process->wait());
	same(false,$process->isRunning());
	$cancellation = new DeferredCancellation();
	$process = start($sleeper,cancellation : $cancellation);
	Loop::delay(0.1,static fn() : null => $cancellation->cancel());
	throws(CancelledError::class,fn() : int => $process->wait(),'cancelled');
	same(false,alive($process->getPid()));
	$cancelled = new DeferredCancellation();
	$cancelled->cancel();
	throws(CancelledError::class,fn() : Process => start($sleeper,cancellation : $cancelled));
	$task = spawn(fn() : Result => run($sleeper));
	delay(0.15);
	$task->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	$process = start($sleeper);
	same('ready',$process->getStdout()->readLine());
	$pid = $process->getPid();
	unset($process);
	eventually(fn() : bool => alive($pid) === false,5,'Dropping the process object stops the process');
});

test('process : applies resource limits and reports its capabilities',function() : void {
	$capabilities = Process::capabilities();
	same(array('pipes','sockets','signals','limits','tree','groups','pty'),array_keys($capabilities));
	same(array(Loop::name() !== 'Swoole' and DIRECTORY_SEPARATOR === chr(47),true,false,false),array($capabilities['pipes'],$capabilities['sockets'],$capabilities['groups'],$capabilities['pty']));
	foreach(array(false,true) as $sockets){
		$result = run(php('echo stream_get_contents(STDIN),"|",intval(stream_isatty(STDOUT));'),input : 'through',sockets : $sockets);
		same('through|0',$result->stdout,'Standard streams work over '.($sockets ? 'sockets' : 'pipes'));
	}
	$capabilities['limits'] || skip('Resource limits need the posix extension');
	$before = posix_getrlimit();
	$result = run(php('echo json_encode(array(posix_getrlimit()["soft openfiles"],posix_getrlimit()["soft core"],posix_getrlimit()["soft cpu"]));'),limits : array('files'=>64,'core'=>0,'cpu'=>30));
	same(array(64,0,30),$result->json());
	same($before,posix_getrlimit(),'The limits of the parent are restored');
	$result = run(php('$file = fopen(sys_get_temp_dir()."/asyncio-limit-".getmypid(),"wb"); $written = @fwrite($file,str_repeat("x",1 << 20)); fclose($file); unlink(sys_get_temp_dir()."/asyncio-limit-".getmypid()); echo intval($written);'),limits : array('filesize'=>4096));
	truthy($result->code !== 0 or intval($result->stdout) <= 4096,'The file size limit is enforced');
	$result = run(php('$started = microtime(true); while(microtime(true) - $started < 10){ } echo "survived";'),limits : array('cpu'=>1),timeout : 15);
	truthy($result->stdout !== 'survived' and $result->code !== 0,'The CPU limit stops the process');
	same($before,posix_getrlimit(),'The limits of the parent are restored');
	$process = start(php('echo getmypid(); usleep(300000);'),limits : array('cpu'=>5,'files'=>64));
	same(strval($process->getPid()),$process->getStdout()->readAll(),'A limited process is not the command itself');
	same(0,$process->wait());
	$result = run(php('echo json_encode(array_slice($argv,1));','a b','it\'s','"q"','$HOME','*',strval(null)),limits : array('cpu'=>5));
	same(array('a b','it\'s','"q"','$HOME','*',strval(null)),$result->json(),'The arguments of a limited process changed');
	$result = script('limits',array('200'),timeout : 60);
	same(array(strval(null),0,array(array('1'=>200),$before['soft cpu'])),array($result->stderr,$result->code,$result->json()),'A CPU limit of a child reached the process that started it');
	throws(ProcessError::class,fn() : Result => run(php('echo 1;'),limits : array('unknown'=>1)),'not supported');
});

test('workers : run tasks in parallel processes with results , errors and progress',function() : void {
	$lines = array();
	$pool = workers(max : 3,output : function(string $line) use(& $lines) : void {
		$lines []= $line;
	});
	$stop = ticker($ticks);
	$started = microtime(true);
	same(array('a'=>1,'b'=>4,'c'=>9,'d'=>16,'e'=>25,'f'=>36),array_combine(array('a','b','c','d','e','f'),array_map(static fn(mixed $future) : int => $future->await(),array_map(fn(int $number) : mixed => $pool->submit('Tak\Asyncio\Tests\Tasks\square',array($number,60)),range(1,6)))));
	same(array('x'=>49,'y'=>64),$pool->map(array('x'=>7,'y'=>8),'Tak\Asyncio\Tests\Tasks\square'));
	$elapsed = microtime(true) - $started;
	$stop();
	truthy($ticks >= 6,'The loop kept running while the workers were busy , ticks '.$ticks);
	same(3,$pool->getStats()['workers']);
	$timed = microtime(true);
	$futures = array_map(fn(int $number) : mixed => $pool->submit('Tak\Asyncio\Tests\Tasks\square',array($number,150)),range(1,6));
	same(array(1,4,9,16,25,36),array_map(static fn(mixed $future) : int => $future->await(),$futures));
	$parallel = microtime(true) - $timed;
	truthy($parallel >= 0.29 and $parallel < 0.8,'Six tasks of 150 ms on three workers take two rounds , took '.round($parallel,3));
	$identity = $pool->run('Tak\Asyncio\Tests\Tasks\identity');
	truthy($identity['pid'] !== getmypid() and $identity['worker'] === true and $identity['task'] > 0);
	same(array(false,null),array(\Tak\Asyncio\Process\Worker::isWorker(),\Tak\Asyncio\Process\Worker::getTask()));
	same(21,$pool->run(new Multiplier(7),array(3)));
	same(12,$pool->run(array(Multiplier::class,'triple'),array(4)));
	same(15,$pool->run(Multiplier::class.'::triple',array(5)));
	same(18,$pool->run(array(new Multiplier(1),'triple'),array(6)));
	same('olleh',$pool->run('strrev',array('hello')));
	same(array('nested'=>array(1,2.5,null,true),'object'=>'2024'),array('nested'=>$pool->run('array_values',array(array(1,2.5,null,true))),'object'=>$pool->run(array(\DateTimeImmutable::class,'createFromFormat'),array('Y-m-d','2024-05-06'))->format('Y')));
	same(1 << 21,strlen($pool->run('Tak\Asyncio\Tests\Tasks\blob',array(1 << 21))));
	same(1 << 21,$pool->run('strlen',array(str_repeat('p',1 << 21))));
	$seen = array();
	same('finished',$pool->run('Tak\Asyncio\Tests\Tasks\progress',array(3),progress : function(array $update) use(& $seen) : void {
		$seen []= $update['step'].'/'.$update['of'];
	}));
	same(array('1/3','2/3','3/3'),$seen);
	eventually(function() use(& $lines) : bool {
		return in_array('printed by the task',$lines,true);
	},2,'The output of a task is relayed to the parent');
	$error = throws(WorkerError::class,fn() : mixed => $pool->run('Tak\Asyncio\Tests\Tasks\fail',array('bad input')),'bad input');
	same(array(42,\DomainException::class),array($error->getCode(),$error->getOriginalClass()));
	truthy(str_contains(strval($error->getOrigin()),'tasks.php') and str_contains(strval($error->getRemoteTrace()),'#0'));
	throws(WorkerError::class,fn() : mixed => $pool->run('asyncio_missing_function'),'is not callable inside the worker');
	throws(WorkerError::class,fn() : mixed => $pool->run('Tak\Asyncio\Tests\Tasks\closure'),'can not be serialized');
	throws(ProcessError::class,fn() : mixed => $pool->run(fn() : int => 1),'Closures can not be sent');
	throws(ProcessError::class,fn() : mixed => $pool->run('strlen',array(fn() : int => 1)),'can not be serialized');
	same(4,$pool->run('Tak\Asyncio\Tests\Tasks\square',array(2)),'The workers keep serving after failed tasks');
	$stats = $pool->getStats();
	same(array(0,0,0,0),array($stats['queued'],$stats['running'],$stats['crashed'],$stats['busy']));
	truthy($stats['completed'] >= 20 and $stats['failed'] === 3 and $stats['spawned'] === 3);
	same(3,count($pool->getWorkers()));
	truthy($pool->getWorkers()[0]['pid'] > 0 and $pool->getWorkers()[0]['tasks'] > 0);
	$small = workers(max : 1,maxMessageSize : 4096);
	throws(ProcessError::class,fn() : mixed => $small->run('strlen',array(str_repeat('x',8192))),'larger than 4096 bytes');
	throws(WorkerError::class,fn() : mixed => $small->run('Tak\Asyncio\Tests\Tasks\blob',array(8192)),'larger than 4096 bytes');
	same(9,$small->run('Tak\Asyncio\Tests\Tasks\square',array(3)));
	same(hash('sha256','offloaded'),offload('hash','sha256','offloaded'));
	\Tak\Asyncio\Process\pool()->close(1);
});

test('workers : recover from crashes , time out , cancel and retry tasks',function() : void {
	$pool = workers(max : 2);
	same(4,$pool->run('Tak\Asyncio\Tests\Tasks\square',array(2)));
	$error = throws(WorkerError::class,fn() : mixed => $pool->run('Tak\Asyncio\Tests\Tasks\crash'),'The worker stopped while running the task');
	truthy(str_contains($error->getMessage(),'137') or str_contains($error->getMessage(),'exit code 3'),$error->getMessage());
	same(9,$pool->run('Tak\Asyncio\Tests\Tasks\square',array(3)),'A crashed worker is replaced');
	same(1,$pool->getStats()['crashed']);
	$started = microtime(true);
	throws(TimeoutError::class,fn() : mixed => $pool->run('Tak\Asyncio\Tests\Tasks\spin',timeout : 0.2),'did not finish within 0.2 seconds');
	truthy(microtime(true) - $started < 1.5);
	$cancellation = new DeferredCancellation();
	Loop::delay(0.15,static fn() : null => $cancellation->cancel());
	throws(CancelledError::class,fn() : mixed => $pool->run('Tak\Asyncio\Tests\Tasks\spin',cancellation : $cancellation));
	$task = spawn(fn() : mixed => $pool->run('Tak\Asyncio\Tests\Tasks\spin'));
	delay(0.15);
	same(1,$pool->getStats()['running']);
	$task->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	eventually(fn() : bool => $pool->getStats()['running'] === 0 and $pool->getStats()['busy'] === 0,2,'Cancelling the task stops its worker');
	same(16,$pool->run('Tak\Asyncio\Tests\Tasks\square',array(4)),'The pool keeps working after a timeout and cancellations');
	$stats = $pool->getStats();
	same(array(1,1,2),array($stats['crashed'],$stats['timeouts'],$stats['cancelled']));
	$queued = workers(max : 1);
	$first = $queued->submit('Tak\Asyncio\Tests\Tasks\square',array(5,300));
	$cancellation = new DeferredCancellation();
	$second = $queued->submit('Tak\Asyncio\Tests\Tasks\square',array(6),cancellation : $cancellation);
	$cancellation->cancel();
	throws(CancelledError::class,fn() : mixed => $second->await());
	same(array(25,1),array($first->await(),$queued->getStats()['spawned']),'Cancelling a queued task leaves the worker alone');
	$marker = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-once-'.getmypid().'-'.mt_rand();
	$retrying = workers(max : 1,retries : 1);
	same('second attempt',$retrying->run('Tak\Asyncio\Tests\Tasks\once',array($marker)));
	same(array(1,1),array($retrying->getStats()['retried'],$retrying->getStats()['crashed']));
	unlink($marker);
	throws(WorkerError::class,fn() : mixed => $retrying->run('Tak\Asyncio\Tests\Tasks\crash'),'The worker stopped');
	same(2,$retrying->getStats()['retried']);
	$limited = workers(max : 1,taskTimeout : 0.2);
	throws(TimeoutError::class,fn() : mixed => $limited->run('Tak\Asyncio\Tests\Tasks\spin'));
	same(49,$limited->run('Tak\Asyncio\Tests\Tasks\square',array(7)));
	$broken = workers(max : 2,bootstrap : array(__DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'broken.php'),startTimeout : 5);
	throws(WorkerError::class,fn() : mixed => $broken->run('strlen',array('x')),'can not be started');
	throws(ProcessError::class,fn() : WorkerPool => new WorkerPool(bootstrap : __DIR__.'/fixtures/missing.php'),'was not found');
	$missing = workers(max : 1,binary : 'asyncio-missing-php');
	throws(WorkerError::class,fn() : mixed => $missing->run('strlen',array('x')),'was not found');
});

test('workers : bound the queue , order tasks , recycle and stop idle workers and close gracefully',function() : void {
	$log = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-order-'.getmypid().'-'.mt_rand();
	$order = static function(WorkerPool $pool,array $priorities) use($log) : array {
		@unlink($log);
		$pool->run('strlen',array('warm'));
		$futures = array($pool->submit('Tak\Asyncio\Tests\Tasks\record',array($log,'first',120)));
		delay(0.05);
		foreach($priorities as $label => $priority){
			$futures []= $pool->submit('Tak\Asyncio\Tests\Tasks\record',array($log,strval($label)),priority : $priority);
		}
		array_map(static fn(mixed $future) : mixed => $future->await(),$futures);
		$lines = file($log,FILE_IGNORE_NEW_LINES);
		unlink($log);
		return $lines;
	};
	same(array('first','a','b','c'),$order(workers(max : 1),array('a'=>0,'b'=>0,'c'=>0)));
	same(array('first','c','b','a'),$order(workers(max : 1,policy : 'lifo'),array('a'=>0,'b'=>0,'c'=>0)));
	same(array('first','urgent','a','b','low'),$order(workers(max : 1),array('a'=>0,'low'=>-5,'urgent'=>9,'b'=>0)));
	throws(\InvalidArgumentException::class,fn() : WorkerPool => new WorkerPool(policy : 'random'));
	$bounded = workers(max : 1,queueSize : 2);
	$futures = array();
	$submitted = 0;
	$producer = async(function() use($bounded,& $futures,& $submitted) : void {
		for($i = 1;$i <= 6;$i++){
			$futures []= $bounded->submit('Tak\Asyncio\Tests\Tasks\square',array($i,60));
			$submitted++;
		}
	});
	delay(0.03);
	truthy($submitted <= 3 and $bounded->getStats()['queued'] <= 2,'The producer waits when the queue is full , submitted '.$submitted);
	$producer->await();
	same(array(1,4,9,16,25,36),array_map(static fn(mixed $future) : int => $future->await(),$futures));
	same(1,$bounded->getStats()['spawned']);
	$recycled = workers(max : 1,maxTasks : 2);
	$pids = array();
	for($i = 0;$i < 5;$i++){
		$pids []= $recycled->run('Tak\Asyncio\Tests\Tasks\identity')['pid'];
	}
	same(array(3,2),array(count(array_unique($pids)),$recycled->getStats()['recycled']),'A worker is replaced after its task limit');
	truthy($pids[0] === $pids[1] and $pids[1] !== $pids[2] and $pids[2] === $pids[3]);
	$elastic = workers(max : 3,min : 1,idleTimeout : 0.2,heartbeat : 0.1);
	eventually(fn() : bool => $elastic->getStats()['idle'] === 1,5,'The minimum number of workers is started up front');
	$elastic->map(range(1,6),'Tak\Asyncio\Tests\Tasks\square',2);
	same(3,$elastic->getStats()['workers']);
	$pids = array_column($elastic->getWorkers(),'pid');
	eventually(fn() : bool => $elastic->getStats()['workers'] === 1,3,'Idle workers above the minimum are stopped');
	$kept = $elastic->getWorkers()[0]['pid'];
	truthy(in_array($kept,$pids,true),'The worker that is kept is not a new one');
	$samples = array();
	for($i = 0;$i < 60;$i++){
		delay(0.005);
		$samples []= $elastic->getStats()['idle'];
	}
	same(array(1,array(1),$kept),array($elastic->getStats()['workers'],array_values(array_unique($samples)),$elastic->getWorkers()[0]['pid']),'One worker is kept and stays idle while its health is checked');
	truthy($elastic->getWorkers()[0]['memory'] > 0,'The health check reports the memory of idle workers');
	$pid = $elastic->getWorkers()[0]['pid'];
	function_exists('posix_kill') || skip('Kill Processes need the posix extension');
	posix_kill($pid,9);
	eventually(fn() : bool => $elastic->getStats()['idle'] === 1 and $elastic->getWorkers()[0]['pid'] !== $pid,3,'A worker that dies while idle is replaced');
	same(64,$elastic->run('Tak\Asyncio\Tests\Tasks\square',array(8)));
	$closing = workers(max : 2);
	$slow = $closing->submit('Tak\Asyncio\Tests\Tasks\square',array(9,200));
	$queued = array($closing->submit('Tak\Asyncio\Tests\Tasks\square',array(10,200)),$closing->submit('Tak\Asyncio\Tests\Tasks\square',array(11,50)));
	delay(0.05);
	$started = microtime(true);
	$closing->close(5);
	truthy(microtime(true) - $started < 2);
	same(array(81,100,121),array($slow->await(),$queued[0]->await(),$queued[1]->await()),'Closing waits for the accepted tasks');
	same(array(0,true),array($closing->getStats()['workers'],$closing->isClosed()));
	throws(ClosedError::class,fn() : mixed => $closing->run('strlen',array('x')),'closed');
	$abrupt = workers(max : 1);
	$running = $abrupt->submit('Tak\Asyncio\Tests\Tasks\spin');
	$waiting = $abrupt->submit('Tak\Asyncio\Tests\Tasks\square',array(2));
	delay(0.15);
	$pid = $abrupt->getWorkers()[0]['pid'];
	$started = microtime(true);
	$abrupt->close(0.2);
	truthy(microtime(true) - $started < 2);
	throws(ClosedError::class,fn() : mixed => $running->await(),'closed before the task finished');
	throws(ClosedError::class,fn() : mixed => $waiting->await());
	eventually(fn() : bool => alive($pid) === false,2,'Closing stops the workers');
});

?>