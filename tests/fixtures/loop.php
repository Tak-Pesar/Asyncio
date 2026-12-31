<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Process\Process;

use function Tak\Asyncio\async;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Process\run;

use function Tak\Asyncio\File\read;

use function Tak\Asyncio\File\write;

use function Tak\Asyncio\File\exists;

use function Tak\Asyncio\File\isFile;

use function Tak\Asyncio\File\isDirectory;

use function Tak\Asyncio\File\getSize;

use function Tak\Asyncio\File\touch;

use function Tak\Asyncio\File\move;

use function Tak\Asyncio\File\listFiles;

use function Tak\Asyncio\File\deleteFile;

use function Tak\Asyncio\File\createDirectory;

use function Tak\Asyncio\File\deleteDirectory;

use function Tak\Asyncio\ByteStream\getStdin;

use function Tak\Asyncio\ByteStream\getStdout;

require dirname(__DIR__).DIRECTORY_SEPARATOR.'bootstrap.php';

Loop::set($argv[1]);

$scenarios = array(
	'files'=>static function(string $directory) : void {
		$file = $directory.DIRECTORY_SEPARATOR.'top.txt';
		$log = array(write($file,'top level'),read($file),read('file://'.$file),exists($file),isFile($file),isDirectory($directory),getSize($file));
		$log []= touch($directory.DIRECTORY_SEPARATOR.'touched.txt');
		$log []= move($directory.DIRECTORY_SEPARATOR.'touched.txt',$directory.DIRECTORY_SEPARATOR.'moved.txt');
		$log []= createDirectory($directory.DIRECTORY_SEPARATOR.'made'.DIRECTORY_SEPARATOR.'deep');
		$log []= listFiles($directory);
		$log []= deleteFile($directory.DIRECTORY_SEPARATOR.'moved.txt');
		$log []= deleteDirectory($directory.DIRECTORY_SEPARATOR.'made');
		try {
			read($directory.DIRECTORY_SEPARATOR.'missing.txt');
		} catch(\Exception $error){
			$log []= str_contains($error->getMessage(),'Could not open file');
		}
		Loop::queue(static function() use($file,& $log) : void {
			$log []= read($file);
		});
		Loop::run();
		$log []= read($file);
		echo json_encode($log);
	},
	'phar'=>static function(string $path) : void {
		$log = array(read($path));
		Loop::queue(static function() use($path,& $log) : void {
			$log []= read($path);
			$log []= async(read(...),$path)->await();
		});
		Loop::run();
		$log []= read($path);
		echo json_encode($log);
	},
	'exit'=>static function(string $where) : void {
		register_shutdown_function(static function() : void {
			echo 'shutdown';
		});
		$leave = static function() : never {
			echo 'leaving ';
			exit(7);
		};
		match($where){
			'queue' => Loop::queue($leave),
			'defer' => Loop::defer($leave),
			'delay' => Loop::delay(0.01,$leave),
			'repeat' => Loop::repeat(0.01,$leave),
			'async' => Loop::queue(static fn() : mixed => async($leave)->await()),
			'spawn' => Loop::queue(static fn() : mixed => spawn($leave)->await()),
			'nested' => Loop::queue(static fn() : mixed => async(static fn() : mixed => async($leave)->await())->await()),
			'waited' => Loop::queue(static function() use($leave) : void {
				delay(0.01);
				$leave();
			}),
			'signal' => Loop::queue(static function() use($leave) : void {
				Loop::onSignal(Process::SIGUSR1,$leave);
				delay(0.05);
				posix_kill(getmypid(),Process::SIGUSR1);
			}),
			'readable' => Loop::queue(static function() use($leave) : void {
				$pair = stream_socket_pair(DIRECTORY_SEPARATOR === chr(92) ? STREAM_PF_INET : STREAM_PF_UNIX,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
				fwrite($pair[1],'x');
				Loop::onReadable($pair[0],$leave);
				delay(1);
			})
		};
		Loop::queue(static function() : void {
			delay(1);
			echo 'late ';
		});
		Loop::run();
		echo 'returned ';
	},
	'message'=>static function() : void {
		Loop::queue(static function() : void {
			async(static function() : never {
				delay(0.01);
				exit('bye');
			})->await();
			echo 'late ';
		});
		Loop::run();
		echo 'returned ';
	},
	'twice'=>static function() : void {
		Loop::queue(static function() : void {
			delay(0.01);
			echo 'first ';
		});
		Loop::run();
		echo 'returned ';
		Loop::unreference(Loop::repeat(0.005,static fn() : null => null));
		Loop::queue(static function() : void {
			delay(0.01);
			echo 'second ';
		});
		Loop::run();
		echo 'returned ';
		Loop::delay(0.01,static function() : void {
			echo 'third ';
		});
		Loop::run();
		echo 'returned ';
		Loop::run();
		echo 'empty';
	},
	'nested'=>static function() : void {
		Loop::queue(static function() : void {
			Loop::queue(static function() : void {
				delay(0.05);
				echo 'inner ';
			});
			echo 'calling ';
			Loop::run();
		});
		Loop::run();
		echo 'outer';
	},
	'unreferenced'=>static function() : void {
		Loop::unreference(Loop::repeat(0.005,static fn() : null => null));
		Loop::unreference(Loop::delay(30,static fn() : null => null));
		$id = Loop::delay(30,static fn() : null => null);
		Loop::reference(Loop::unreference($id));
		Loop::unreference($id);
		$pair = stream_socket_pair(DIRECTORY_SEPARATOR === chr(92) ? STREAM_PF_INET : STREAM_PF_UNIX,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
		Loop::unreference(Loop::onReadable($pair[0],static fn() : null => null));
		if(function_exists('posix_kill') and (Loop::name() === 'Swoole' or extension_loaded('pcntl'))){
			Loop::unreference(Loop::onSignal(Process::SIGUSR2,static fn() : null => null));
		}
		Loop::queue(static function() : void {
			delay(0.02);
			echo 'done ';
		});
		Loop::run();
		echo 'returned';
	},
	'handler'=>static function() : void {
		$log = array();
		Loop::setErrorHandler(static function(\Throwable $error) use(& $log) : void {
			$log []= $error->getMessage();
		});
		$pair = stream_socket_pair(DIRECTORY_SEPARATOR === chr(92) ? STREAM_PF_INET : STREAM_PF_UNIX,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
		fwrite($pair[1],'x');
		Loop::queue(static fn() : never => throw new \Exception('queue'));
		Loop::defer(static fn() : never => throw new \Exception('defer'));
		Loop::delay(0.01,static fn() : never => throw new \Exception('delay'));
		Loop::repeat(0.01,static function(string $id) : never {
			Loop::cancel($id);
			throw new \Exception('repeat');
		});
		Loop::onReadable($pair[0],static function(string $id) : never {
			Loop::cancel($id);
			throw new \Exception('readable');
		});
		Loop::queue(static function() use(& $log) : void {
			delay(0.08);
			$log []= 'survived';
		});
		Loop::run();
		echo json_encode($log);
	},
	'uncaught'=>static function(string $where) : void {
		$where === 'rethrown' && Loop::setErrorHandler(static fn(\Throwable $error) : never => throw $error);
		$fail = static fn() : never => throw new \LogicException('nobody caught this');
		match($where){
			'queue' => Loop::queue($fail),
			'defer' => Loop::defer($fail),
			default => Loop::delay(0.01,$fail)
		};
		Loop::run();
		echo 'returned';
	},
	'collision'=>static function() : void {
		Loop::queue(static function() : void {
			$started = microtime(true);
			$tasks = array();
			for($i = 0;$i < 6;$i++){
				$tasks []= async(static function() use($started) : float {
					delay(0.2);
					return microtime(true) - $started;
				});
				$tasks []= async(static function() use($started) : float {
					async(static function() : void {
						delay(0.2);
					})->await();
					return microtime(true) - $started;
				});
			}
			$ids = array();
			for($i = 0;$i < 40;$i++){
				$ids []= Loop::delay(0.01,static fn() : null => null);
			}
			delay(0.05);
			foreach($ids as $id){
				Loop::cancel($id);
			}
			echo json_encode(array_map(static fn(object $task) : bool => $task->await() >= 0.19,$tasks));
		});
		Loop::run();
	},
	'waiting'=>static function() : void {
		$log = array();
		$pair = stream_socket_pair(DIRECTORY_SEPARATOR === chr(92) ? STREAM_PF_INET : STREAM_PF_UNIX,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
		fwrite($pair[1],'x');
		Loop::onReadable($pair[0],static function(string $id,mixed $stream) use(& $log) : void {
			Loop::cancel($id);
			delay(0.01);
			$log []= 'readable '.fread($stream,10);
		});
		Loop::onWritable($pair[1],static function(string $id) use(& $log) : void {
			Loop::cancel($id);
			delay(0.01);
			$log []= 'writable';
		});
		Loop::delay(0.01,static function() use(& $log) : void {
			delay(0.01);
			$log []= 'delay';
		});
		Loop::repeat(0.01,static function(string $id) use(& $log) : void {
			Loop::cancel($id);
			delay(0.01);
			$log []= 'repeat';
		});
		Loop::defer(static function() use(& $log) : void {
			delay(0.01);
			$log []= 'defer';
		});
		Loop::run();
		sort($log);
		echo json_encode($log);
	},
	'signals'=>static function() : void {
		$log = array();
		Loop::queue(static function() use(& $log) : void {
			$first = Loop::onSignal(Process::SIGUSR1,static function(string $id,int $signal) use(& $log) : void {
				$log []= 'first '.$signal;
			});
			$second = Loop::onSignal(Process::SIGUSR1,static function(string $id,int $signal) use(& $log) : void {
				$log []= 'second '.$signal;
			});
			$third = Loop::onSignal(Process::SIGUSR2,static function(string $id,int $signal) use(& $log) : void {
				$log []= 'third '.$signal;
				delay(0.01);
				$log []= 'third waited';
			});
			$log []= array(Loop::isReferenced($first),Loop::isReferenced(Loop::unreference($second)),Loop::isReferenced(Loop::reference($second)));
			delay(0.05);
			posix_kill(getmypid(),Process::SIGUSR1);
			delay(0.05);
			Loop::cancel($first);
			posix_kill(getmypid(),Process::SIGUSR1);
			delay(0.05);
			posix_kill(getmypid(),Process::SIGUSR2);
			delay(0.08);
			Loop::cancel($second);
			Loop::cancel($third);
			Loop::cancel($third);
		});
		Loop::run();
		echo json_encode($log);
	},
	'restored'=>static function() : void {
		Loop::queue(static function() : void {
			$id = Loop::onSignal(Process::SIGTERM,static function() : void {
				echo 'caught ';
			});
			delay(0.05);
			posix_kill(getmypid(),Process::SIGTERM);
			delay(0.05);
			Loop::cancel($id);
			delay(0.05);
			echo 'removed ';
			posix_kill(getmypid(),Process::SIGTERM);
			delay(0.5);
			echo 'alive ';
		});
		Loop::run();
	},
	'limits'=>static function(string $rounds) : void {
		$started = microtime(true);
		while(microtime(true) - $started < 1.2){
			hash('sha256',strval($started));
		}
		Loop::queue(static function() use($rounds) : void {
			$seen = array();
			for($i = 0;$i < intval($rounds);$i++){
				$seen []= trim(run(array('sh','-c','ulimit -S -t'),limits : array('cpu'=>1))->stdout);
			}
			echo json_encode(array(array_count_values($seen),posix_getrlimit()['soft cpu']));
		});
		Loop::run();
	},
	'stdio'=>static function() : void {
		Loop::queue(static function() : void {
			$stdout = getStdout();
			foreach(array('first','second','third') as $prompt){
				$stdout->write($prompt.' : ');
			}
			$stdout->write(strrev(trim(strval(getStdin()->read()))));
		});
		Loop::run();
	}
);

call_user_func_array($scenarios[$argv[2]],array_slice($argv,3));

?>